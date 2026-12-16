//! Admin client.
//!
//! The main object is the [`AdminClient`] struct.
//!
//! [`AdminClient`]: struct.AdminClient.html

use std::collections::HashMap;
use std::ffi::{c_char, c_void, CStr, CString};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::thread::{self, JoinHandle};
use std::time::Duration;
use std::{ptr, slice};

use futures_channel::oneshot;
use futures_util::future::{self, Either, FutureExt};
use futures_util::ready;

use rdkafka_sys as rdsys;
use rdkafka_sys::rd_kafka_AlterConfigOpType_t;
use rdkafka_sys::types::*;

use crate::client::{Client, ClientContext, DefaultClientContext, NativeQueue};
use crate::config::{ClientConfig, FromClientConfig, FromClientConfigAndContext};
use crate::error::{IsError, KafkaError, KafkaResult, RDKafkaError};
use crate::log::{trace, warn};
use crate::util::{cstr_to_owned, AsCArray, ErrBuf, IntoOpaque, KafkaDrop, NativePtr, Timeout};
use crate::TopicPartitionList;

//
// ********** ADMIN CLIENT **********
//

/// A client for the Kafka admin API.
///
/// `AdminClient` provides programmatic access to managing a Kafka cluster,
/// notably manipulating topics, partitions, and configuration paramaters.
pub struct AdminClient<C: ClientContext> {
    client: Client<C>,
    queue: Arc<NativeQueue>,
    should_stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl<C: ClientContext> AdminClient<C> {
    /// Creates new topics according to the provided `NewTopic` specifications.
    ///
    /// Note that while the API supports creating multiple topics at once, it
    /// is not transactional. Creation of some topics may succeed while others
    /// fail. Be sure to check the result of each individual operation.
    pub fn create_topics<'a, I>(
        &self,
        topics: I,
        opts: &AdminOptions,
    ) -> impl Future<Output = KafkaResult<Vec<TopicResult>>>
    where
        I: IntoIterator<Item = &'a NewTopic<'a>>,
    {
        match self.create_topics_inner(topics, opts) {
            Ok(rx) => Either::Left(CreateTopicsFuture { rx }),
            Err(err) => Either::Right(future::err(err)),
        }
    }

    fn create_topics_inner<'a, I>(
        &self,
        topics: I,
        opts: &AdminOptions,
    ) -> KafkaResult<oneshot::Receiver<NativeEvent>>
    where
        I: IntoIterator<Item = &'a NewTopic<'a>>,
    {
        let mut native_topics = Vec::new();
        let mut err_buf = ErrBuf::new();
        for t in topics {
            native_topics.push(t.to_native(&mut err_buf)?);
        }
        let (native_opts, rx) = opts.to_native(self.client.native_ptr(), &mut err_buf)?;
        unsafe {
            rdsys::rd_kafka_CreateTopics(
                self.client.native_ptr(),
                native_topics.as_c_array(),
                native_topics.len(),
                native_opts.ptr(),
                self.queue.ptr(),
            );
        }
        Ok(rx)
    }

    /// Deletes the named topics.
    ///
    /// Note that while the API supports deleting multiple topics at once, it is
    /// not transactional. Deletion of some topics may succeed while others
    /// fail. Be sure to check the result of each individual operation.
    pub fn delete_topics(
        &self,
        topic_names: &[&str],
        opts: &AdminOptions,
    ) -> impl Future<Output = KafkaResult<Vec<TopicResult>>> {
        match self.delete_topics_inner(topic_names, opts) {
            Ok(rx) => Either::Left(DeleteTopicsFuture { rx }),
            Err(err) => Either::Right(future::err(err)),
        }
    }

    fn delete_topics_inner(
        &self,
        topic_names: &[&str],
        opts: &AdminOptions,
    ) -> KafkaResult<oneshot::Receiver<NativeEvent>> {
        let mut native_topics = Vec::new();
        let mut err_buf = ErrBuf::new();
        for tn in topic_names {
            let tn_c = CString::new(*tn)?;
            let native_topic = unsafe {
                NativeDeleteTopic::from_ptr(rdsys::rd_kafka_DeleteTopic_new(tn_c.as_ptr())).unwrap()
            };
            native_topics.push(native_topic);
        }
        let (native_opts, rx) = opts.to_native(self.client.native_ptr(), &mut err_buf)?;
        unsafe {
            rdsys::rd_kafka_DeleteTopics(
                self.client.native_ptr(),
                native_topics.as_c_array(),
                native_topics.len(),
                native_opts.ptr(),
                self.queue.ptr(),
            );
        }
        Ok(rx)
    }

    /// Deletes the named groups.
    pub fn delete_groups(
        &self,
        group_names: &[&str],
        opts: &AdminOptions,
    ) -> impl Future<Output = KafkaResult<Vec<GroupResult>>> {
        match self.delete_groups_inner(group_names, opts) {
            Ok(rx) => Either::Left(DeleteGroupsFuture { rx }),
            Err(err) => Either::Right(future::err(err)),
        }
    }

    fn delete_groups_inner(
        &self,
        group_names: &[&str],
        opts: &AdminOptions,
    ) -> KafkaResult<oneshot::Receiver<NativeEvent>> {
        let mut native_groups = Vec::new();
        let mut err_buf = ErrBuf::new();
        for gn in group_names {
            let gn_t = CString::new(*gn)?;
            let native_group = unsafe {
                NativeDeleteGroup::from_ptr(rdsys::rd_kafka_DeleteGroup_new(gn_t.as_ptr())).unwrap()
            };
            native_groups.push(native_group);
        }
        let (native_opts, rx) = opts.to_native(self.client.native_ptr(), &mut err_buf)?;

        unsafe {
            rdsys::rd_kafka_DeleteGroups(
                self.client.native_ptr(),
                native_groups.as_c_array(),
                native_groups.len(),
                native_opts.ptr(),
                self.queue.ptr(),
            )
        }
        Ok(rx)
    }

    /// Adds additional partitions to existing topics according to the provided
    /// `NewPartitions` specifications.
    ///
    /// Note that while the API supports creating partitions for multiple topics
    /// at once, it is not transactional. Creation of partitions for some topics
    /// may succeed while others fail. Be sure to check the result of each
    /// individual operation.
    pub fn create_partitions<'a, I>(
        &self,
        partitions: I,
        opts: &AdminOptions,
    ) -> impl Future<Output = KafkaResult<Vec<TopicResult>>>
    where
        I: IntoIterator<Item = &'a NewPartitions<'a>>,
    {
        match self.create_partitions_inner(partitions, opts) {
            Ok(rx) => Either::Left(CreatePartitionsFuture { rx }),
            Err(err) => Either::Right(future::err(err)),
        }
    }

    fn create_partitions_inner<'a, I>(
        &self,
        partitions: I,
        opts: &AdminOptions,
    ) -> KafkaResult<oneshot::Receiver<NativeEvent>>
    where
        I: IntoIterator<Item = &'a NewPartitions<'a>>,
    {
        let mut native_partitions = Vec::new();
        let mut err_buf = ErrBuf::new();
        for p in partitions {
            native_partitions.push(p.to_native(&mut err_buf)?);
        }
        let (native_opts, rx) = opts.to_native(self.client.native_ptr(), &mut err_buf)?;
        unsafe {
            rdsys::rd_kafka_CreatePartitions(
                self.client.native_ptr(),
                native_partitions.as_c_array(),
                native_partitions.len(),
                native_opts.ptr(),
                self.queue.ptr(),
            );
        }
        Ok(rx)
    }

    /// Deletes records from a topic.
    ///
    /// The provided `offsets` is a topic partition list specifying which
    /// records to delete from a list of topic partitions. For each entry in the
    /// list, the messages at offsets before the specified offsets (exclusive)
    /// in the specified partition will be deleted. Use offset [`crate::Offset::End`]
    /// to delete all records in the partition.
    ///
    /// Returns a topic partition list describing the result of the deletion. If
    /// the operation succeeded for a partition, the offset for that partition
    /// will be set to the post-deletion low-water mark for that partition. If
    /// the operation failed for a partition, there will be an error for that
    /// partition's entry in the list.
    pub fn delete_records(
        &self,
        offsets: &TopicPartitionList,
        opts: &AdminOptions,
    ) -> impl Future<Output = KafkaResult<TopicPartitionList>> {
        match self.delete_records_inner(offsets, opts) {
            Ok(rx) => Either::Left(DeleteRecordsFuture { rx }),
            Err(err) => Either::Right(future::err(err)),
        }
    }

    fn delete_records_inner(
        &self,
        offsets: &TopicPartitionList,
        opts: &AdminOptions,
    ) -> KafkaResult<oneshot::Receiver<NativeEvent>> {
        let mut err_buf = ErrBuf::new();
        let delete_records = unsafe {
            NativeDeleteRecords::from_ptr(rdsys::rd_kafka_DeleteRecords_new(offsets.ptr()))
        }
        .ok_or_else(|| KafkaError::AdminOpCreation(err_buf.to_string()))?;
        let (native_opts, rx) = opts.to_native(self.client.native_ptr(), &mut err_buf)?;
        unsafe {
            rdsys::rd_kafka_DeleteRecords(
                self.client.native_ptr(),
                &mut delete_records.ptr(),
                1,
                native_opts.ptr(),
                self.queue.ptr(),
            );
        }
        Ok(rx)
    }

    /// Retrieves the configuration parameters for the specified resources.
    ///
    /// Note that while the API supports describing multiple configurations at
    /// once, it is not transactional. There is no guarantee that you will see
    /// a consistent snapshot of the configuration across different resources.
    pub fn describe_configs<'a, I>(
        &self,
        configs: I,
        opts: &AdminOptions,
    ) -> impl Future<Output = KafkaResult<Vec<ConfigResourceResult>>>
    where
        I: IntoIterator<Item = &'a ResourceSpecifier<'a>>,
    {
        match self.describe_configs_inner(configs, opts) {
            Ok(rx) => Either::Left(DescribeConfigsFuture { rx }),
            Err(err) => Either::Right(future::err(err)),
        }
    }

    fn describe_configs_inner<'a, I>(
        &self,
        configs: I,
        opts: &AdminOptions,
    ) -> KafkaResult<oneshot::Receiver<NativeEvent>>
    where
        I: IntoIterator<Item = &'a ResourceSpecifier<'a>>,
    {
        let mut native_configs = Vec::new();
        let mut err_buf = ErrBuf::new();
        for c in configs {
            let (name, typ) = match c {
                ResourceSpecifier::Topic(name) => (
                    CString::new(*name)?,
                    RDKafkaResourceType::RD_KAFKA_RESOURCE_TOPIC,
                ),
                ResourceSpecifier::Group(name) => (
                    CString::new(*name)?,
                    RDKafkaResourceType::RD_KAFKA_RESOURCE_GROUP,
                ),
                ResourceSpecifier::Broker(id) => (
                    CString::new(format!("{}", id))?,
                    RDKafkaResourceType::RD_KAFKA_RESOURCE_BROKER,
                ),
            };
            native_configs.push(unsafe {
                NativeConfigResource::from_ptr(rdsys::rd_kafka_ConfigResource_new(
                    typ,
                    name.as_ptr(),
                ))
                .unwrap()
            });
        }
        let (native_opts, rx) = opts.to_native(self.client.native_ptr(), &mut err_buf)?;
        unsafe {
            rdsys::rd_kafka_DescribeConfigs(
                self.client.native_ptr(),
                native_configs.as_c_array(),
                native_configs.len(),
                native_opts.ptr(),
                self.queue.ptr(),
            );
        }
        Ok(rx)
    }

    /// Retrieves ACLs that match the supplied filter.
    ///
    /// Use [`AclBindingFilter::matching_resource`] to find ACLs that apply to
    /// a named resource, including wildcard and prefix rules.
    /// The request future borrows the client while pending. The completed
    /// bindings own their data independently of the client.
    ///
    /// ```compile_fail,E0505
    /// # use rdkafka::admin::{AclBindingFilter, AdminClient, AdminOptions};
    /// # use rdkafka::client::DefaultClientContext;
    /// # fn example(client: AdminClient<DefaultClientContext>) {
    /// let lookup = client.describe_acls(&AclBindingFilter::default(), &AdminOptions::new());
    /// drop(client);
    /// drop(lookup);
    /// # }
    /// ```
    ///
    /// On large ACL inventories, prefer a filter for a specific resource.
    /// The bundled librdkafka revision uses stack space proportional to the
    /// size of the returned ACL strings while parsing the response.
    /// It can also abort the process if a response contains more than 100,000
    /// resource groups or more than 100,000 ACLs for any one resource.
    /// A resource-specific filter can still exceed the per-resource limit.
    ///
    /// With the bundled librdkafka revision, a broker rejection can appear as
    /// an empty list. Use this API with an ACL-enabled broker and a client that
    /// has Cluster Describe permission. An empty list alone does not establish
    /// that the broker authorized the request.
    ///
    /// The bundled client rejects filters for `RD_KAFKA_RESOURCE_TRANSACTIONAL_ID`.
    /// In results, it reports transactional ID, user and delegation-token
    /// resources and token operations as `UNKNOWN`.
    pub fn describe_acls(
        &self,
        filter: &AclBindingFilter<'_>,
        opts: &AdminOptions,
    ) -> impl Future<Output = KafkaResult<Vec<AclBinding>>> + '_ {
        let rx = self.describe_acls_inner(filter, opts);
        async move {
            let event = rx?.await.map_err(|_| KafkaError::Canceled)?;
            event.check_error()?;
            // SAFETY: the event is live; the typed accessor checks the event type.
            let result = unsafe { rdsys::rd_kafka_event_DescribeAcls_result(event.ptr()) };
            if result.is_null() {
                return Err(KafkaError::AdminOpCreation(
                    "describe ACLs received a response of the wrong type".into(),
                ));
            }

            let mut count = 0;
            // SAFETY: the non-null result is owned by the live event.
            let bindings = unsafe { rdsys::rd_kafka_DescribeAcls_result_acls(result, &mut count) };
            if count == 0 {
                return Ok(Vec::new());
            }
            if bindings.is_null() {
                return Err(KafkaError::AdminOpCreation(
                    "describe ACLs omitted its result array".into(),
                ));
            }
            // SAFETY: librdkafka returns an array of count pointers owned by the
            // event. Each pointer is checked and converted before the event drops.
            unsafe { slice::from_raw_parts(bindings, count) }
                .iter()
                .map(|&binding| {
                    // SAFETY: each non-null pointer refers to an event-owned ACL.
                    let binding = unsafe { binding.as_ref() }.ok_or_else(|| {
                        KafkaError::AdminOpCreation("describe ACLs returned a null binding".into())
                    })?;
                    AclBinding::from_native(binding)
                })
                .collect()
        }
    }

    fn describe_acls_inner(
        &self,
        filter: &AclBindingFilter<'_>,
        opts: &AdminOptions,
    ) -> KafkaResult<oneshot::Receiver<NativeEvent>> {
        let mut err_buf = ErrBuf::new();
        let filter = filter.to_native(&mut err_buf)?;
        let (options, rx) = opts.to_native(self.client.native_ptr(), &mut err_buf)?;
        // SAFETY: the request objects and queue are live. librdkafka copies the
        // filter and options before returning and sends the response to the queue.
        unsafe {
            rdsys::rd_kafka_DescribeAcls(
                self.client.native_ptr(),
                filter.ptr(),
                options.ptr(),
                self.queue.ptr(),
            );
        }
        Ok(rx)
    }

    /// Describe the cluster. Use [`AdminOptions::include_authorized_operations`]
    /// to request the caller's permissions.
    ///
    /// Only call this method with brokers that consistently return a cluster ID
    /// in Metadata responses (version 2 or later). If the ID is absent, the
    /// bundled librdkafka can dereference a null pointer and crash the process
    /// before this future returns.
    pub fn describe_cluster(
        &self,
        opts: &AdminOptions,
    ) -> impl Future<Output = KafkaResult<ClusterDescription>> + '_ {
        let rx = self.describe_cluster_inner(opts);
        async move {
            let event = rx?.await.map_err(|_| KafkaError::Canceled)?;
            event.check_error()?;
            // SAFETY: the typed accessor checks the live event's type.
            let result = unsafe { rdsys::rd_kafka_event_DescribeCluster_result(event.ptr()) };
            if result.is_null() {
                return Err(KafkaError::AdminOpCreation(
                    "expected a DescribeCluster response".into(),
                ));
            }
            let mut count = 0;
            // SAFETY: the event owns both fields. Copy them before the event drops.
            unsafe {
                let id = rdsys::rd_kafka_DescribeCluster_result_cluster_id(result);
                let controller = rdsys::rd_kafka_DescribeCluster_result_controller(result);
                let controller_id =
                    (!controller.is_null()).then(|| rdsys::rd_kafka_Node_id(controller));
                let ops = rdsys::rd_kafka_DescribeCluster_result_authorized_operations(
                    result, &mut count,
                );
                Ok(ClusterDescription {
                    id: if id.is_null() {
                        None
                    } else {
                        copy_cluster_id(CStr::from_ptr(id), controller_id)
                    },
                    authorized_operations: copy_operations(ops, count)?,
                })
            }
        }
    }

    fn describe_cluster_inner(
        &self,
        opts: &AdminOptions,
    ) -> KafkaResult<oneshot::Receiver<NativeEvent>> {
        let (options, rx) = opts.to_native(self.client.native_ptr(), &mut ErrBuf::new())?;
        // SAFETY: the client and queue are live. Kafka copies the options.
        unsafe {
            rdsys::rd_kafka_DescribeCluster(
                self.client.native_ptr(),
                options.ptr(),
                self.queue.ptr(),
            );
        }
        Ok(rx)
    }

    /// Describe named topics in request order. Each topic can fail independently.
    /// Use [`AdminOptions::include_authorized_operations`] to request permissions.
    ///
    /// When the negotiated Metadata version is below 4 (Kafka before 0.11),
    /// the request cannot disable automatic topic creation. If the broker has
    /// `auto.create.topics.enable=true`, describing a missing topic can create it
    /// and return a successful description.
    pub fn describe_topics<'a, I>(
        &self,
        topics: I,
        opts: &AdminOptions,
    ) -> impl Future<Output = KafkaResult<Vec<TopicDescriptionResult>>> + '_
    where
        I: IntoIterator<Item = &'a str>,
    {
        let rx = self.describe_topics_inner(topics, opts);
        async move {
            let (rx, expected) = rx?;
            let event = rx.await.map_err(|_| KafkaError::Canceled)?;
            event.check_error()?;
            // SAFETY: the typed accessor checks the live event's type.
            let result = unsafe { rdsys::rd_kafka_event_DescribeTopics_result(event.ptr()) };
            if result.is_null() {
                return Err(KafkaError::AdminOpCreation(
                    "expected a DescribeTopics response".into(),
                ));
            }
            let mut count = 0;
            // SAFETY: result is live and count points to writable memory.
            let topics =
                unsafe { rdsys::rd_kafka_DescribeTopics_result_topics(result, &mut count) };
            if topics.is_null() || count != expected {
                return Err(KafkaError::AdminOpCreation(format!(
                    "expected {expected} topic descriptions, received {count}"
                )));
            }
            // SAFETY: the array and each non-null entry are owned by the live event.
            unsafe { slice::from_raw_parts(topics, count) }
                .iter()
                .map(|&topic| {
                    // SAFETY: non-null descriptions are valid until the event drops.
                    let topic = unsafe { topic.as_ref() }.ok_or_else(|| {
                        KafkaError::AdminOpCreation("missing topic description".into())
                    })?;
                    TopicDescription::from_native(topic)
                })
                .collect()
        }
    }

    fn describe_topics_inner<'a, I>(
        &self,
        topics: I,
        opts: &AdminOptions,
    ) -> KafkaResult<(oneshot::Receiver<NativeEvent>, usize)>
    where
        I: IntoIterator<Item = &'a str>,
    {
        let topics = topics
            .into_iter()
            .map(|name| {
                if name.is_empty() || name.len() > i16::MAX as usize {
                    return Err(KafkaError::AdminOpCreation(
                        "invalid topic name length".into(),
                    ));
                }
                Ok(CString::new(name)?)
            })
            .collect::<KafkaResult<Vec<_>>>()?;
        if topics.is_empty() {
            return Err(KafkaError::AdminOpCreation("no topics to describe".into()));
        }
        let mut names: Vec<_> = topics.iter().map(|name| name.as_ptr()).collect();
        // SAFETY: the collection copies the live NUL-terminated names.
        let collection = unsafe {
            NativePtr::from_ptr(rdsys::rd_kafka_TopicCollection_of_topic_names(
                names.as_mut_ptr(),
                names.len(),
            ))
        }
        .ok_or_else(|| KafkaError::AdminOpCreation("creating topic collection failed".into()))?;
        let (options, rx) = opts.to_native(self.client.native_ptr(), &mut ErrBuf::new())?;
        // SAFETY: Kafka copies the collection and options before returning.
        unsafe {
            rdsys::rd_kafka_DescribeTopics(
                self.client.native_ptr(),
                collection.ptr(),
                options.ptr(),
                self.queue.ptr(),
            );
        }
        Ok((rx, topics.len()))
    }

    /// Sets configuration parameters for the specified resources,
    /// resetting unspecified parameters to their default values.
    ///
    /// Note that while the API supports altering multiple resources at once, it
    /// is not transactional. Alteration of some resources may succeed while
    /// others fail. Be sure to check the result of each individual operation.
    pub fn alter_configs<'a, I>(
        &self,
        configs: I,
        opts: &AdminOptions,
    ) -> impl Future<Output = KafkaResult<Vec<AlterConfigsResult>>>
    where
        I: IntoIterator<Item = &'a AlterConfig<'a>>,
    {
        match self.alter_configs_inner(configs, opts) {
            Ok(rx) => Either::Left(AlterConfigsFuture { rx }),
            Err(err) => Either::Right(future::err(err)),
        }
    }

    fn alter_configs_inner<'a, I>(
        &self,
        configs: I,
        opts: &AdminOptions,
    ) -> KafkaResult<oneshot::Receiver<NativeEvent>>
    where
        I: IntoIterator<Item = &'a AlterConfig<'a>>,
    {
        let mut native_configs = Vec::new();
        let mut err_buf = ErrBuf::new();
        for c in configs {
            native_configs.push(c.to_native(&mut err_buf)?);
        }
        let (native_opts, rx) = opts.to_native(self.client.native_ptr(), &mut err_buf)?;
        unsafe {
            rdsys::rd_kafka_AlterConfigs(
                self.client.native_ptr(),
                native_configs.as_c_array(),
                native_configs.len(),
                native_opts.ptr(),
                self.queue.ptr(),
            );
        }
        Ok(rx)
    }

    /// Incrementally sets or deletes configuration entries without resetting
    /// unspecified entries. Requires Kafka brokers version 2.3.0 or later.
    ///
    /// Changes to each resource are atomic, but changes across resources are not
    /// transactional. Check each resource's result as well as the request result.
    ///
    /// ```no_run
    /// # use rdkafka::admin::{AdminClient, AdminOptions, IncrementalAlterConfig, ResourceSpecifier};
    /// # use rdkafka::client::DefaultClientContext;
    /// # async fn example(admin: &AdminClient<DefaultClientContext>) -> Result<(), Box<dyn std::error::Error>> {
    /// let change = IncrementalAlterConfig::new(ResourceSpecifier::Topic("events"))
    ///     .set("retention.ms", "-1")
    ///     .delete("retention.bytes");
    /// for result in admin.incremental_alter_configs([&change], &AdminOptions::new()).await? {
    ///     result.map_err(|(resource, error)| format!("{resource:?}: {error:?}"))?;
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn incremental_alter_configs<'a, I>(
        &self,
        configs: I,
        opts: &AdminOptions,
    ) -> impl Future<Output = KafkaResult<Vec<AlterConfigsResult>>>
    where
        I: IntoIterator<Item = &'a IncrementalAlterConfig<'a>>,
    {
        match self.incremental_alter_configs_inner(configs, opts) {
            Ok(rx) => Either::Left(IncrementalAlterConfigsFuture { rx }),
            Err(err) => Either::Right(future::err(err)),
        }
    }

    fn incremental_alter_configs_inner<'a, I>(
        &self,
        configs: I,
        opts: &AdminOptions,
    ) -> KafkaResult<oneshot::Receiver<NativeEvent>>
    where
        I: IntoIterator<Item = &'a IncrementalAlterConfig<'a>>,
    {
        let mut native_configs = Vec::new();
        let mut err_buf = ErrBuf::new();
        for config in configs {
            native_configs.push(config.to_native()?);
        }
        let (native_opts, rx) = opts.to_native(self.client.native_ptr(), &mut err_buf)?;
        // SAFETY: all request objects outlive the enqueue and the response is sent on `queue`.
        unsafe {
            rdsys::rd_kafka_IncrementalAlterConfigs(
                self.client.native_ptr(),
                native_configs.as_c_array(),
                native_configs.len(),
                native_opts.ptr(),
                self.queue.ptr(),
            );
        }
        Ok(rx)
    }

    /// Returns the client underlying this admin client.
    pub fn inner(&self) -> &Client<C> {
        &self.client
    }
}

impl FromClientConfig for AdminClient<DefaultClientContext> {
    fn from_config(config: &ClientConfig) -> KafkaResult<AdminClient<DefaultClientContext>> {
        AdminClient::from_config_and_context(config, DefaultClientContext)
    }
}

impl<C: ClientContext> FromClientConfigAndContext<C> for AdminClient<C> {
    fn from_config_and_context(config: &ClientConfig, context: C) -> KafkaResult<AdminClient<C>> {
        let native_config = config.create_native_config()?;
        // librdkafka only provides consumer and producer types. We follow the
        // example of the Python bindings in choosing to pretend to be a
        // producer, as producer clients are allegedly more lightweight. [0]
        //
        // [0]: https://github.com/confluentinc/confluent-kafka-python/blob/bfb07dfbca47c256c840aaace83d3fe26c587360/confluent_kafka/src/Admin.c#L1492-L1493
        let client = Client::new(
            config,
            native_config,
            RDKafkaType::RD_KAFKA_PRODUCER,
            context,
        )?;
        let queue = Arc::new(client.new_native_queue());
        let should_stop = Arc::new(AtomicBool::new(false));
        let handle = start_poll_thread(queue.clone(), should_stop.clone());
        Ok(AdminClient {
            client,
            queue,
            should_stop,
            handle: Some(handle),
        })
    }
}

impl<C: ClientContext> Drop for AdminClient<C> {
    fn drop(&mut self) {
        trace!("Stopping polling");
        self.should_stop.store(true, Ordering::Relaxed);
        trace!("Waiting for polling thread termination");
        match self.handle.take().unwrap().join() {
            Ok(()) => trace!("Polling stopped"),
            Err(e) => warn!("Failure while terminating thread: {:?}", e),
        };
    }
}

fn start_poll_thread(queue: Arc<NativeQueue>, should_stop: Arc<AtomicBool>) -> JoinHandle<()> {
    thread::Builder::new()
        .name("admin client polling thread".into())
        .spawn(move || {
            trace!("Admin polling thread loop started");
            loop {
                let event = queue.poll(Duration::from_millis(100));
                if event.is_null() {
                    if should_stop.load(Ordering::Relaxed) {
                        // We received nothing and the thread should stop, so
                        // break the loop.
                        break;
                    }
                    continue;
                }
                let event = unsafe { NativeEvent::from_ptr(event).unwrap() };
                let tx: Box<oneshot::Sender<NativeEvent>> =
                    unsafe { IntoOpaque::from_ptr(rdsys::rd_kafka_event_opaque(event.ptr())) };
                let _ = tx.send(event);
            }
            trace!("Admin polling thread loop terminated");
        })
        .expect("Failed to start polling thread")
}

pub(crate) type NativeEvent = NativePtr<RDKafkaEvent>;

unsafe impl KafkaDrop for RDKafkaEvent {
    const TYPE: &'static str = "event";
    const DROP: unsafe extern "C" fn(*mut Self) = rdsys::rd_kafka_event_destroy;
}

unsafe impl Send for NativeEvent {}
unsafe impl Sync for NativeEvent {}

impl NativePtr<RDKafkaEvent> {
    fn check_error(&self) -> KafkaResult<()> {
        let err = unsafe { rdsys::rd_kafka_event_error(self.ptr()) };
        if err.is_error() {
            Err(KafkaError::AdminOp(err.into()))
        } else {
            Ok(())
        }
    }
}

//
// ********** ADMIN OPTIONS **********
//

/// Options for an admin API request.
#[derive(Default)]
pub struct AdminOptions {
    include_authorized_operations: bool,
    request_timeout: Option<Timeout>,
    operation_timeout: Option<Timeout>,
    validate_only: bool,
    broker_id: Option<i32>,
}

impl AdminOptions {
    /// Creates a new `AdminOptions`.
    pub fn new() -> AdminOptions {
        AdminOptions::default()
    }

    /// Request authorized operations in cluster and topic descriptions.
    /// Disabled by default.
    pub fn include_authorized_operations(mut self, include: bool) -> Self {
        self.include_authorized_operations = include;
        self
    }

    /// Sets the overall request timeout, including broker lookup, request
    /// transmission, operation time on broker, and response.
    ///
    /// Defaults to the `socket.timeout.ms` configuration parameter.
    pub fn request_timeout<T: Into<Timeout>>(mut self, timeout: Option<T>) -> Self {
        self.request_timeout = timeout.map(Into::into);
        self
    }

    /// Sets the broker's operation timeout, such as the timeout for
    /// CreateTopics to complete the creation of topics on the controller before
    /// returning a result to the application.
    ///
    /// If unset (the default), the API calls will return immediately after
    /// triggering the operation.
    ///
    /// Only the CreateTopics, DeleteTopics, and CreatePartitions API calls
    /// respect this option.
    pub fn operation_timeout<T: Into<Timeout>>(mut self, timeout: Option<T>) -> Self {
        self.operation_timeout = timeout.map(Into::into);
        self
    }

    /// Tells the broker to only validate the request, without performing the
    /// requested operation.
    ///
    /// Defaults to false.
    pub fn validate_only(mut self, validate_only: bool) -> Self {
        self.validate_only = validate_only;
        self
    }

    /// Override what broker the admin request will be sent to.
    ///
    /// By default, a reasonable broker will be selected automatically. See the
    /// librdkafka docs on `rd_kafka_AdminOptions_set_broker` for details.
    pub fn broker_id<T: Into<Option<i32>>>(mut self, broker_id: T) -> Self {
        self.broker_id = broker_id.into();
        self
    }

    fn to_native(
        &self,
        client: *mut RDKafka,
        err_buf: &mut ErrBuf,
    ) -> KafkaResult<(NativeAdminOptions, oneshot::Receiver<NativeEvent>)> {
        let native_opts = unsafe {
            NativeAdminOptions::from_ptr(rdsys::rd_kafka_AdminOptions_new(
                client,
                RDKafkaAdminOp::RD_KAFKA_ADMIN_OP_ANY,
            ))
            .unwrap()
        };

        if let Some(timeout) = self.request_timeout {
            let res = unsafe {
                rdsys::rd_kafka_AdminOptions_set_request_timeout(
                    native_opts.ptr(),
                    timeout.as_millis(),
                    err_buf.as_mut_ptr(),
                    err_buf.capacity(),
                )
            };
            check_rdkafka_invalid_arg(res, err_buf)?;
        }

        if let Some(timeout) = self.operation_timeout {
            let res = unsafe {
                rdsys::rd_kafka_AdminOptions_set_operation_timeout(
                    native_opts.ptr(),
                    timeout.as_millis(),
                    err_buf.as_mut_ptr(),
                    err_buf.capacity(),
                )
            };
            check_rdkafka_invalid_arg(res, err_buf)?;
        }

        if self.validate_only {
            let res = unsafe {
                rdsys::rd_kafka_AdminOptions_set_validate_only(
                    native_opts.ptr(),
                    1, // true
                    err_buf.as_mut_ptr(),
                    err_buf.capacity(),
                )
            };
            check_rdkafka_invalid_arg(res, err_buf)?;
        }

        if let Some(broker_id) = self.broker_id {
            let res = unsafe {
                rdsys::rd_kafka_AdminOptions_set_broker(
                    native_opts.ptr(),
                    broker_id,
                    err_buf.as_mut_ptr(),
                    err_buf.capacity(),
                )
            };
            check_rdkafka_invalid_arg(res, err_buf)?;
        }

        if self.include_authorized_operations {
            // SAFETY: options is live. The returned error, if any, transfers to the wrapper.
            let error = unsafe {
                RDKafkaError::from_ptr(
                    rdsys::rd_kafka_AdminOptions_set_include_authorized_operations(
                        native_opts.ptr(),
                        1,
                    ),
                )
            };
            if error.is_error() {
                return Err(KafkaError::AdminOpCreation(error.to_string()));
            }
        }

        let (tx, rx) = oneshot::channel();
        let tx = Box::into_raw(Box::new(tx)) as *mut c_void;
        unsafe { rdsys::rd_kafka_AdminOptions_set_opaque(native_opts.ptr(), tx) };

        Ok((native_opts, rx))
    }
}

unsafe impl KafkaDrop for RDKafkaAdminOptions {
    const TYPE: &'static str = "admin options";
    const DROP: unsafe extern "C" fn(*mut Self) = rdsys::rd_kafka_AdminOptions_destroy;
}

type NativeAdminOptions = NativePtr<RDKafkaAdminOptions>;

fn check_rdkafka_invalid_arg(res: RDKafkaRespErr, err_buf: &ErrBuf) -> KafkaResult<()> {
    match res.into() {
        RDKafkaErrorCode::NoError => Ok(()),
        RDKafkaErrorCode::InvalidArgument => {
            let msg = if err_buf.len() == 0 {
                "invalid argument".into()
            } else {
                err_buf.to_string()
            };
            Err(KafkaError::AdminOpCreation(msg))
        }
        res => Err(KafkaError::AdminOpCreation(format!(
            "setting admin options returned unexpected error code {}",
            res
        ))),
    }
}

//
// ********** RESPONSE HANDLING **********
//

/// The result of an individual CreateTopic, DeleteTopic, or
/// CreatePartition operation.
pub type TopicResult = Result<String, (String, RDKafkaErrorCode)>;

fn build_topic_results(topics: *const *const RDKafkaTopicResult, n: usize) -> Vec<TopicResult> {
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        let topic = unsafe { *topics.add(i) };
        let name = unsafe { cstr_to_owned(rdsys::rd_kafka_topic_result_name(topic)) };
        let err = unsafe { rdsys::rd_kafka_topic_result_error(topic) };
        if err.is_error() {
            out.push(Err((name, err.into())));
        } else {
            out.push(Ok(name));
        }
    }
    out
}

/// The result of a DeleteGroup operation.
pub type GroupResult = Result<String, (String, RDKafkaErrorCode)>;

fn build_group_results(groups: *const *const RDKafkaGroupResult, n: usize) -> Vec<GroupResult> {
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        let group = unsafe { *groups.add(i) };
        let name = unsafe { cstr_to_owned(rdsys::rd_kafka_group_result_name(group)) };
        let err = unsafe {
            let err = rdsys::rd_kafka_group_result_error(group);
            rdsys::rd_kafka_error_code(err)
        };
        if err.is_error() {
            out.push(Err((name, err.into())));
        } else {
            out.push(Ok(name));
        }
    }
    out
}

//
// Create topic handling
//

/// Configuration for a CreateTopic operation.
#[derive(Debug)]
pub struct NewTopic<'a> {
    /// The name of the new topic.
    pub name: &'a str,
    /// The initial number of partitions.
    pub num_partitions: i32,
    /// The initial replication configuration.
    pub replication: TopicReplication<'a>,
    /// The initial configuration parameters for the topic.
    pub config: Vec<(&'a str, &'a str)>,
}

impl<'a> NewTopic<'a> {
    /// Creates a new `NewTopic`.
    pub fn new(
        name: &'a str,
        num_partitions: i32,
        replication: TopicReplication<'a>,
    ) -> NewTopic<'a> {
        NewTopic {
            name,
            num_partitions,
            replication,
            config: Vec::new(),
        }
    }

    /// Sets a new parameter in the initial topic configuration.
    pub fn set(mut self, key: &'a str, value: &'a str) -> NewTopic<'a> {
        self.config.push((key, value));
        self
    }

    fn to_native(&self, err_buf: &mut ErrBuf) -> KafkaResult<NativeNewTopic> {
        let name = CString::new(self.name)?;
        let repl = match self.replication {
            TopicReplication::Fixed(n) => n,
            TopicReplication::Variable(partitions) => {
                if partitions.len() as i32 != self.num_partitions {
                    return Err(KafkaError::AdminOpCreation(format!(
                        "replication configuration for topic '{}' assigns {} partition(s), \
                         which does not match the specified number of partitions ({})",
                        self.name,
                        partitions.len(),
                        self.num_partitions,
                    )));
                }
                -1
            }
        };
        // N.B.: we wrap topic immediately, so that it is destroyed via the
        // NativeNewTopic's Drop implementation if replica assignment or config
        // installation fails.
        let topic = unsafe {
            NativeNewTopic::from_ptr(rdsys::rd_kafka_NewTopic_new(
                name.as_ptr(),
                self.num_partitions,
                repl,
                err_buf.as_mut_ptr(),
                err_buf.capacity(),
            ))
        }
        .ok_or_else(|| KafkaError::AdminOpCreation(err_buf.to_string()))?;

        if let TopicReplication::Variable(assignment) = self.replication {
            for (partition_id, broker_ids) in assignment.iter().enumerate() {
                let res = unsafe {
                    rdsys::rd_kafka_NewTopic_set_replica_assignment(
                        topic.ptr(),
                        partition_id as i32,
                        broker_ids.as_ptr() as *mut i32,
                        broker_ids.len(),
                        err_buf.as_mut_ptr(),
                        err_buf.capacity(),
                    )
                };
                check_rdkafka_invalid_arg(res, err_buf)?;
            }
        }
        for (key, val) in &self.config {
            let key_c = CString::new(*key)?;
            let val_c = CString::new(*val)?;
            let res = unsafe {
                rdsys::rd_kafka_NewTopic_set_config(topic.ptr(), key_c.as_ptr(), val_c.as_ptr())
            };
            check_rdkafka_invalid_arg(res, err_buf)?;
        }
        Ok(topic)
    }
}

/// An assignment of partitions to replicas.
///
/// Each element in the outer slice corresponds to the partition with that
/// index. The inner slice specifies the broker IDs to which replicas of that
/// partition should be assigned.
pub type PartitionAssignment<'a> = &'a [&'a [i32]];

/// Replication configuration for a new topic.
#[derive(Debug)]
pub enum TopicReplication<'a> {
    /// All partitions should use the same fixed replication factor.
    Fixed(i32),
    /// Each partition should use the replica assignment from
    /// `PartitionAssignment`.
    Variable(PartitionAssignment<'a>),
}

type NativeNewTopic = NativePtr<RDKafkaNewTopic>;

unsafe impl KafkaDrop for RDKafkaNewTopic {
    const TYPE: &'static str = "new topic";
    const DROP: unsafe extern "C" fn(*mut Self) = rdsys::rd_kafka_NewTopic_destroy;
}

struct CreateTopicsFuture {
    rx: oneshot::Receiver<NativeEvent>,
}

impl Future for CreateTopicsFuture {
    type Output = KafkaResult<Vec<TopicResult>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let event = ready!(self.rx.poll_unpin(cx)).map_err(|_| KafkaError::Canceled)?;
        event.check_error()?;
        let res = unsafe { rdsys::rd_kafka_event_CreateTopics_result(event.ptr()) };
        if res.is_null() {
            let typ = unsafe { rdsys::rd_kafka_event_type(event.ptr()) };
            return Poll::Ready(Err(KafkaError::AdminOpCreation(format!(
                "create topics request received response of incorrect type ({})",
                typ
            ))));
        }
        let mut n = 0;
        let topics = unsafe { rdsys::rd_kafka_CreateTopics_result_topics(res, &mut n) };
        Poll::Ready(Ok(build_topic_results(topics, n)))
    }
}

//
// Delete topic handling
//

type NativeDeleteTopic = NativePtr<RDKafkaDeleteTopic>;

unsafe impl KafkaDrop for RDKafkaDeleteTopic {
    const TYPE: &'static str = "delete topic";
    const DROP: unsafe extern "C" fn(*mut Self) = rdsys::rd_kafka_DeleteTopic_destroy;
}

struct DeleteTopicsFuture {
    rx: oneshot::Receiver<NativeEvent>,
}

impl Future for DeleteTopicsFuture {
    type Output = KafkaResult<Vec<TopicResult>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let event = ready!(self.rx.poll_unpin(cx)).map_err(|_| KafkaError::Canceled)?;
        event.check_error()?;
        let res = unsafe { rdsys::rd_kafka_event_DeleteTopics_result(event.ptr()) };
        if res.is_null() {
            let typ = unsafe { rdsys::rd_kafka_event_type(event.ptr()) };
            return Poll::Ready(Err(KafkaError::AdminOpCreation(format!(
                "delete topics request received response of incorrect type ({})",
                typ
            ))));
        }
        let mut n = 0;
        let topics = unsafe { rdsys::rd_kafka_DeleteTopics_result_topics(res, &mut n) };
        Poll::Ready(Ok(build_topic_results(topics, n)))
    }
}

//
// Delete group handling
//

type NativeDeleteGroup = NativePtr<RDKafkaDeleteGroup>;

unsafe impl KafkaDrop for RDKafkaDeleteGroup {
    const TYPE: &'static str = "delete group";
    const DROP: unsafe extern "C" fn(*mut Self) = rdsys::rd_kafka_DeleteGroup_destroy;
}

struct DeleteGroupsFuture {
    rx: oneshot::Receiver<NativeEvent>,
}

impl Future for DeleteGroupsFuture {
    type Output = KafkaResult<Vec<GroupResult>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let event = ready!(self.rx.poll_unpin(cx)).map_err(|_| KafkaError::Canceled)?;
        event.check_error()?;
        let res = unsafe { rdsys::rd_kafka_event_DeleteGroups_result(event.ptr()) };
        if res.is_null() {
            let typ = unsafe { rdsys::rd_kafka_event_type(event.ptr()) };
            return Poll::Ready(Err(KafkaError::AdminOpCreation(format!(
                "delete groups request received response of incorrect type ({})",
                typ
            ))));
        }
        let mut n = 0;
        let groups = unsafe { rdsys::rd_kafka_DeleteGroups_result_groups(res, &mut n) };
        Poll::Ready(Ok(build_group_results(groups, n)))
    }
}

//
// Create partitions handling
//

/// Configuration for a CreatePartitions operation.
pub struct NewPartitions<'a> {
    /// The name of the topic to which partitions should be added.
    pub topic_name: &'a str,
    /// The total number of partitions after the operation completes.
    pub new_partition_count: usize,
    /// The replica assignments for the new partitions.
    pub assignment: Option<PartitionAssignment<'a>>,
}

impl<'a> NewPartitions<'a> {
    /// Creates a new `NewPartitions`.
    pub fn new(topic_name: &'a str, new_partition_count: usize) -> NewPartitions<'a> {
        NewPartitions {
            topic_name,
            new_partition_count,
            assignment: None,
        }
    }

    /// Sets the partition replica assignment for the new partitions. Only
    /// assignments for newly created replicas should be included.
    pub fn assign(mut self, assignment: PartitionAssignment<'a>) -> NewPartitions<'a> {
        self.assignment = Some(assignment);
        self
    }

    fn to_native(&self, err_buf: &mut ErrBuf) -> KafkaResult<NativeNewPartitions> {
        let name = CString::new(self.topic_name)?;
        if let Some(assignment) = self.assignment {
            // If assignment contains more than self.new_partition_count
            // entries, we'll trip an assertion in librdkafka that crashes the
            // process. Note that this check isn't a guarantee that the
            // partition assignment is valid, since the assignment should only
            // contain entries for the *new* partitions added, and not any
            // existing partitions, but we can let the server handle that
            // validation--we just need to make sure not to crash librdkafka.
            if assignment.len() > self.new_partition_count {
                return Err(KafkaError::AdminOpCreation(format!(
                    "partition assignment for topic '{}' assigns {} partition(s), \
                     which is more than the requested total number of partitions ({})",
                    self.topic_name,
                    assignment.len(),
                    self.new_partition_count,
                )));
            }
        }
        // N.B.: we wrap partition immediately, so that it is destroyed via
        // NativeNewPartitions's Drop implementation if replica assignment or
        // config installation fails.
        let partitions = unsafe {
            NativeNewPartitions::from_ptr(rdsys::rd_kafka_NewPartitions_new(
                name.as_ptr(),
                self.new_partition_count,
                err_buf.as_mut_ptr(),
                err_buf.capacity(),
            ))
        }
        .ok_or_else(|| KafkaError::AdminOpCreation(err_buf.to_string()))?;

        if let Some(assignment) = self.assignment {
            for (partition_id, broker_ids) in assignment.iter().enumerate() {
                let res = unsafe {
                    rdsys::rd_kafka_NewPartitions_set_replica_assignment(
                        partitions.ptr(),
                        partition_id as i32,
                        broker_ids.as_ptr() as *mut i32,
                        broker_ids.len(),
                        err_buf.as_mut_ptr(),
                        err_buf.capacity(),
                    )
                };
                check_rdkafka_invalid_arg(res, err_buf)?;
            }
        }
        Ok(partitions)
    }
}

type NativeNewPartitions = NativePtr<RDKafkaNewPartitions>;

unsafe impl KafkaDrop for RDKafkaNewPartitions {
    const TYPE: &'static str = "new partitions";
    const DROP: unsafe extern "C" fn(*mut Self) = rdsys::rd_kafka_NewPartitions_destroy;
}

struct CreatePartitionsFuture {
    rx: oneshot::Receiver<NativeEvent>,
}

impl Future for CreatePartitionsFuture {
    type Output = KafkaResult<Vec<TopicResult>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let event = ready!(self.rx.poll_unpin(cx)).map_err(|_| KafkaError::Canceled)?;
        event.check_error()?;
        let res = unsafe { rdsys::rd_kafka_event_CreatePartitions_result(event.ptr()) };
        if res.is_null() {
            let typ = unsafe { rdsys::rd_kafka_event_type(event.ptr()) };
            return Poll::Ready(Err(KafkaError::AdminOpCreation(format!(
                "create partitions request received response of incorrect type ({})",
                typ
            ))));
        }
        let mut n = 0;
        let topics = unsafe { rdsys::rd_kafka_CreatePartitions_result_topics(res, &mut n) };
        Poll::Ready(Ok(build_topic_results(topics, n)))
    }
}

//
// Delete records handling
//

type NativeDeleteRecords = NativePtr<RDKafkaDeleteRecords>;

unsafe impl KafkaDrop for RDKafkaDeleteRecords {
    const TYPE: &'static str = "delete records";
    const DROP: unsafe extern "C" fn(*mut Self) = rdsys::rd_kafka_DeleteRecords_destroy;
}

struct DeleteRecordsFuture {
    rx: oneshot::Receiver<NativeEvent>,
}

impl Future for DeleteRecordsFuture {
    type Output = KafkaResult<TopicPartitionList>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let event = ready!(self.rx.poll_unpin(cx)).map_err(|_| KafkaError::Canceled)?;
        event.check_error()?;
        let res = unsafe { rdsys::rd_kafka_event_DeleteRecords_result(event.ptr()) };
        if res.is_null() {
            let typ = unsafe { rdsys::rd_kafka_event_type(event.ptr()) };
            return Poll::Ready(Err(KafkaError::AdminOpCreation(format!(
                "delete records request received response of incorrect type ({})",
                typ
            ))));
        }
        let tpl = unsafe {
            let tpl = rdsys::rd_kafka_DeleteRecords_result_offsets(res);
            TopicPartitionList::from_ptr(rdsys::rd_kafka_topic_partition_list_copy(tpl))
        };
        Poll::Ready(Ok(tpl))
    }
}

//
// Describe configs handling
//

/// The result of an individual DescribeConfig operation.
pub type ConfigResourceResult = Result<ConfigResource, RDKafkaErrorCode>;

/// Specification of a configurable resource.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum ResourceSpecifier<'a> {
    /// A topic resource, identified by its name.
    Topic(&'a str),
    /// A group resource, identified by its ID.
    Group(&'a str),
    /// A broker resource, identified by its ID.
    Broker(i32),
}

/// A `ResourceSpecifier` that owns its data.
#[derive(Debug, Eq, PartialEq)]
pub enum OwnedResourceSpecifier {
    /// A topic resource, identified by its name.
    Topic(String),
    /// A group resource, identified by its ID.
    Group(String),
    /// A broker resource, identified by its ID.
    Broker(i32),
}

/// The source of a configuration entry.
#[derive(Debug, Eq, PartialEq)]
pub enum ConfigSource {
    /// Unknown. Note that Kafka brokers before v1.1.0 do not reliably provide
    /// configuration source information.
    Unknown,
    /// A dynamic topic configuration.
    DynamicTopic,
    /// A dynamic broker configuration.
    DynamicBroker,
    /// The default dynamic broker configuration.
    DynamicDefaultBroker,
    /// The static broker configuration.
    StaticBroker,
    /// The hardcoded default configuration.
    Default,
}

/// An individual configuration parameter for a `ConfigResource`.
#[derive(Debug, Eq, PartialEq)]
pub struct ConfigEntry {
    /// The name of the configuration parameter.
    pub name: String,
    /// The value of the configuration parameter.
    pub value: Option<String>,
    /// The source of the configuration parameter.
    pub source: ConfigSource,
    /// Whether the configuration parameter is read only.
    pub is_read_only: bool,
    /// Whether the configuration parameter currently has the default value.
    pub is_default: bool,
    /// Whether the configuration parameter contains sensitive data.
    pub is_sensitive: bool,
}

/// A configurable resource and its current configuration values.
#[derive(Debug)]
pub struct ConfigResource {
    /// Identifies the resource.
    pub specifier: OwnedResourceSpecifier,
    /// The current configuration parameters.
    pub entries: Vec<ConfigEntry>,
}

impl ConfigResource {
    /// Builds a `HashMap` of configuration entries, keyed by configuration
    /// entry name.
    pub fn entry_map(&self) -> HashMap<&str, &ConfigEntry> {
        self.entries.iter().map(|e| (&*e.name, e)).collect()
    }

    /// Searches the configuration entries to find the named parameter.
    ///
    /// For more efficient lookups, use `entry_map` to build a `HashMap`
    /// instead.
    pub fn get(&self, name: &str) -> Option<&ConfigEntry> {
        self.entries.iter().find(|e| e.name == name)
    }
}

type NativeConfigResource = NativePtr<RDKafkaConfigResource>;

unsafe impl KafkaDrop for RDKafkaConfigResource {
    const TYPE: &'static str = "config resource";
    const DROP: unsafe extern "C" fn(*mut Self) = rdsys::rd_kafka_ConfigResource_destroy;
}

fn extract_config_specifier(
    resource: *const RDKafkaConfigResource,
) -> KafkaResult<OwnedResourceSpecifier> {
    let typ = unsafe { rdsys::rd_kafka_ConfigResource_type(resource) };
    match typ {
        RDKafkaResourceType::RD_KAFKA_RESOURCE_TOPIC => {
            let name = unsafe { cstr_to_owned(rdsys::rd_kafka_ConfigResource_name(resource)) };
            Ok(OwnedResourceSpecifier::Topic(name))
        }
        RDKafkaResourceType::RD_KAFKA_RESOURCE_GROUP => {
            let name = unsafe { cstr_to_owned(rdsys::rd_kafka_ConfigResource_name(resource)) };
            Ok(OwnedResourceSpecifier::Group(name))
        }
        RDKafkaResourceType::RD_KAFKA_RESOURCE_BROKER => {
            let name = unsafe { CStr::from_ptr(rdsys::rd_kafka_ConfigResource_name(resource)) }
                .to_string_lossy();
            match name.parse::<i32>() {
                Ok(id) => Ok(OwnedResourceSpecifier::Broker(id)),
                Err(_) => Err(KafkaError::AdminOpCreation(format!(
                    "bogus broker ID in kafka response: {}",
                    name
                ))),
            }
        }
        _ => Err(KafkaError::AdminOpCreation(format!(
            "bogus resource type in kafka response: {:?}",
            typ
        ))),
    }
}

fn extract_config_source(config_source: RDKafkaConfigSource) -> KafkaResult<ConfigSource> {
    match config_source {
        RDKafkaConfigSource::RD_KAFKA_CONFIG_SOURCE_UNKNOWN_CONFIG => Ok(ConfigSource::Unknown),
        RDKafkaConfigSource::RD_KAFKA_CONFIG_SOURCE_DYNAMIC_TOPIC_CONFIG => {
            Ok(ConfigSource::DynamicTopic)
        }
        RDKafkaConfigSource::RD_KAFKA_CONFIG_SOURCE_DYNAMIC_BROKER_CONFIG => {
            Ok(ConfigSource::DynamicBroker)
        }
        RDKafkaConfigSource::RD_KAFKA_CONFIG_SOURCE_DYNAMIC_DEFAULT_BROKER_CONFIG => {
            Ok(ConfigSource::DynamicDefaultBroker)
        }
        RDKafkaConfigSource::RD_KAFKA_CONFIG_SOURCE_STATIC_BROKER_CONFIG => {
            Ok(ConfigSource::StaticBroker)
        }
        RDKafkaConfigSource::RD_KAFKA_CONFIG_SOURCE_DEFAULT_CONFIG => Ok(ConfigSource::Default),
        _ => Err(KafkaError::AdminOpCreation(format!(
            "bogus config source type in kafka response: {:?}",
            config_source,
        ))),
    }
}

struct DescribeConfigsFuture {
    rx: oneshot::Receiver<NativeEvent>,
}

impl Future for DescribeConfigsFuture {
    type Output = KafkaResult<Vec<ConfigResourceResult>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let event = ready!(self.rx.poll_unpin(cx)).map_err(|_| KafkaError::Canceled)?;
        event.check_error()?;
        let res = unsafe { rdsys::rd_kafka_event_DescribeConfigs_result(event.ptr()) };
        if res.is_null() {
            let typ = unsafe { rdsys::rd_kafka_event_type(event.ptr()) };
            return Poll::Ready(Err(KafkaError::AdminOpCreation(format!(
                "describe configs request received response of incorrect type ({})",
                typ
            ))));
        }
        let mut n = 0;
        let resources = unsafe { rdsys::rd_kafka_DescribeConfigs_result_resources(res, &mut n) };
        let mut out = Vec::with_capacity(n);
        for i in 0..n {
            let resource = unsafe { *resources.add(i) };
            let specifier = extract_config_specifier(resource)?;
            let mut entries_out = Vec::new();
            let mut n = 0;
            let entries = unsafe { rdsys::rd_kafka_ConfigResource_configs(resource, &mut n) };
            for j in 0..n {
                let entry = unsafe { *entries.add(j) };
                let name = unsafe { cstr_to_owned(rdsys::rd_kafka_ConfigEntry_name(entry)) };
                let value = unsafe {
                    let value = rdsys::rd_kafka_ConfigEntry_value(entry);
                    if value.is_null() {
                        None
                    } else {
                        Some(cstr_to_owned(value))
                    }
                };
                entries_out.push(ConfigEntry {
                    name,
                    value,
                    source: extract_config_source(unsafe {
                        rdsys::rd_kafka_ConfigEntry_source(entry)
                    })?,
                    is_read_only: unsafe { rdsys::rd_kafka_ConfigEntry_is_read_only(entry) } != 0,
                    is_default: unsafe { rdsys::rd_kafka_ConfigEntry_is_default(entry) } != 0,
                    is_sensitive: unsafe { rdsys::rd_kafka_ConfigEntry_is_sensitive(entry) } != 0,
                });
            }
            out.push(Ok(ConfigResource {
                specifier,
                entries: entries_out,
            }))
        }
        Poll::Ready(Ok(out))
    }
}

/// Owned metadata returned by [`AdminClient::describe_cluster`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClusterDescription {
    /// Broker-reported cluster ID, when available. Omitted if the controller
    /// is unknown or its ID makes the native cluster ID unreliable.
    pub id: Option<String>,
    /// Permissions reported for this identity. Empty if omitted or not requested.
    pub authorized_operations: Vec<AclOperation>,
}

fn copy_cluster_id(id: &CStr, controller_id: Option<i32>) -> Option<String> {
    // The bundled Metadata parser copies the length-delimited ID with strlen.
    // Only a leading zero in the following big-endian controller ID terminates
    // the copy at the right byte. An unknown controller is encoded as -1.
    if controller_id?.to_be_bytes()[0] != 0 {
        return None;
    }
    id.to_str().ok().map(str::to_owned)
}

/// Owned metadata returned by [`AdminClient::describe_topics`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TopicDescription {
    /// Kafka topic name.
    pub name: String,
    /// Permissions reported for this identity. Empty if omitted or not requested.
    pub authorized_operations: Vec<AclOperation>,
}

/// A topic description or the failed topic's name and broker error.
pub type TopicDescriptionResult = Result<TopicDescription, (String, RDKafkaErrorCode)>;

// SAFETY: NativePtr owns each collection created by TopicCollection_of_topic_names.
unsafe impl KafkaDrop for rdsys::rd_kafka_TopicCollection_t {
    const TYPE: &'static str = "topic collection";
    const DROP: unsafe extern "C" fn(*mut Self) = rdsys::rd_kafka_TopicCollection_destroy;
}

impl TopicDescription {
    fn from_native(
        topic: &rdsys::rd_kafka_TopicDescription_t,
    ) -> KafkaResult<TopicDescriptionResult> {
        // SAFETY: the topic and all borrowed fields are live for this conversion.
        unsafe {
            let name = rdsys::rd_kafka_TopicDescription_name(topic);
            if name.is_null() {
                return Err(KafkaError::AdminOpCreation("missing topic name".into()));
            }
            let name = cstr_to_owned(name);
            let error = rdsys::rd_kafka_TopicDescription_error(topic);
            if !error.is_null() {
                return Ok(Err((name, rdsys::rd_kafka_error_code(error).into())));
            }
            let mut count = 0;
            let ops = rdsys::rd_kafka_TopicDescription_authorized_operations(topic, &mut count);
            Ok(Ok(Self {
                name,
                authorized_operations: copy_operations(ops, count)?,
            }))
        }
    }
}

/// The caller must keep the event owning the operation array alive until it is copied.
unsafe fn copy_operations(
    ops: *const AclOperation,
    count: usize,
) -> KafkaResult<Vec<AclOperation>> {
    if count == 0 {
        return Ok(Vec::new());
    }
    if ops.is_null() {
        return Err(KafkaError::AdminOpCreation(
            "missing authorized operations".into(),
        ));
    }
    // SAFETY: the native accessor returned count entries owned by the live event.
    Ok(slice::from_raw_parts(ops, count).to_vec())
}

//
// Describe ACLs handling
//

pub use rdsys::{
    rd_kafka_AclOperation_t as AclOperation, rd_kafka_AclPermissionType_t as AclPermissionType,
    rd_kafka_ResourcePatternType_t as AclResourcePatternType,
    rd_kafka_ResourceType_t as AclResourceType,
};

/// Criteria for retrieving ACLs. The default filter matches every ACL.
/// Each string field can contain up to 32,767 bytes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AclBindingFilter<'a> {
    /// The resource type, or `ANY`.
    pub resource_type: AclResourceType,
    /// The resource name, or `None` for any name.
    pub resource_name: Option<&'a str>,
    /// The resource pattern, or `ANY`.
    pub pattern_type: AclResourcePatternType,
    /// The Kafka principal, or `None` for any principal.
    pub principal: Option<&'a str>,
    /// The host, or `None` for any host.
    pub host: Option<&'a str>,
    /// The operation, or `ANY`.
    pub operation: AclOperation,
    /// The permission, or `ANY`.
    pub permission_type: AclPermissionType,
}

impl Default for AclBindingFilter<'_> {
    fn default() -> Self {
        Self {
            resource_type: AclResourceType::RD_KAFKA_RESOURCE_ANY,
            resource_name: None,
            pattern_type: AclResourcePatternType::RD_KAFKA_RESOURCE_PATTERN_ANY,
            principal: None,
            host: None,
            operation: AclOperation::RD_KAFKA_ACL_OPERATION_ANY,
            permission_type: AclPermissionType::RD_KAFKA_ACL_PERMISSION_TYPE_ANY,
        }
    }
}

/// An owned ACL binding returned by the broker.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct AclBinding {
    /// The type of Kafka resource.
    pub resource_type: AclResourceType,
    /// The name or prefix of the Kafka resource.
    pub resource_name: String,
    /// How the resource name is interpreted.
    pub pattern_type: AclResourcePatternType,
    /// The Kafka principal subject to this ACL.
    pub principal: String,
    /// The host or wildcard to which this ACL applies.
    pub host: String,
    /// The operation controlled by this ACL.
    pub operation: AclOperation,
    /// Whether the operation is allowed or denied.
    pub permission_type: AclPermissionType,
}

type NativeAclBinding = NativePtr<rdsys::rd_kafka_AclBinding_t>;

// SAFETY: the native destructor owns both ACL bindings and ACL binding filters.
unsafe impl KafkaDrop for rdsys::rd_kafka_AclBinding_t {
    const TYPE: &'static str = "ACL binding";
    const DROP: unsafe extern "C" fn(*mut Self) = rdsys::rd_kafka_AclBinding_destroy;
}

impl<'a> AclBindingFilter<'a> {
    /// Match all ACLs that apply to a named resource.
    pub fn matching_resource(resource_type: AclResourceType, resource_name: &'a str) -> Self {
        Self {
            resource_type,
            resource_name: Some(resource_name),
            pattern_type: AclResourcePatternType::RD_KAFKA_RESOURCE_PATTERN_MATCH,
            ..Self::default()
        }
    }

    fn to_native(self, err_buf: &mut ErrBuf) -> KafkaResult<NativeAclBinding> {
        // The native DescribeAcls encoder writes string lengths as signed i16 values.
        const MAX_STRING_BYTES: usize = i16::MAX as usize;
        for (field, value) in [
            ("resource name", self.resource_name),
            ("principal", self.principal),
            ("host", self.host),
        ] {
            if value.is_some_and(|value| value.len() > MAX_STRING_BYTES) {
                return Err(KafkaError::AdminOpCreation(format!(
                    "ACL filter {field} exceeds the Kafka limit of {MAX_STRING_BYTES} bytes"
                )));
            }
        }

        let resource_name = self.resource_name.map(CString::new).transpose()?;
        let principal = self.principal.map(CString::new).transpose()?;
        let host = self.host.map(CString::new).transpose()?;
        let as_ptr = |value: &Option<CString>| value.as_deref().map_or(ptr::null(), CStr::as_ptr);
        // SAFETY: the optional strings and error buffer live through the call.
        // librdkafka copies the strings and returns an owned filter on success.
        unsafe {
            NativeAclBinding::from_ptr(rdsys::rd_kafka_AclBindingFilter_new(
                self.resource_type,
                as_ptr(&resource_name),
                self.pattern_type,
                as_ptr(&principal),
                as_ptr(&host),
                self.operation,
                self.permission_type,
                err_buf.as_mut_ptr(),
                err_buf.capacity(),
            ))
        }
        .ok_or_else(|| KafkaError::AdminOpCreation(err_buf.to_string()))
    }
}

impl AclBinding {
    fn from_native(binding: &rdsys::rd_kafka_AclBinding_t) -> KafkaResult<Self> {
        // SAFETY: binding is borrowed from the live DescribeAcls event.
        let error = unsafe { rdsys::rd_kafka_AclBinding_error(binding) };
        if !error.is_null() {
            // SAFETY: the non-null error is owned by the live binding.
            let code = unsafe { rdsys::rd_kafka_error_code(error) };
            return Err(KafkaError::AdminOp(code.into()));
        }

        // SAFETY: the native accessors borrow fields from the live binding.
        unsafe {
            Ok(Self {
                resource_type: rdsys::rd_kafka_AclBinding_restype(binding),
                resource_name: acl_string(rdsys::rd_kafka_AclBinding_name(binding), "name")?,
                pattern_type: rdsys::rd_kafka_AclBinding_resource_pattern_type(binding),
                principal: acl_string(rdsys::rd_kafka_AclBinding_principal(binding), "principal")?,
                host: acl_string(rdsys::rd_kafka_AclBinding_host(binding), "host")?,
                operation: rdsys::rd_kafka_AclBinding_operation(binding),
                permission_type: rdsys::rd_kafka_AclBinding_permission_type(binding),
            })
        }
    }
}

/// Copies a string returned by a live librdkafka ACL binding.
unsafe fn acl_string(value: *const c_char, field: &str) -> KafkaResult<String> {
    if value.is_null() {
        return Err(KafkaError::AdminOpCreation(format!(
            "describe ACLs omitted the binding {field}"
        )));
    }
    // SAFETY: the caller holds the binding that owns this NUL-terminated string.
    CStr::from_ptr(value)
        .to_str()
        .map(str::to_owned)
        .map_err(|err| KafkaError::AdminOpCreation(format!("invalid ACL {field}: {err}")))
}

#[cfg(test)]
mod describe_tests {
    use super::*;

    #[test]
    fn cluster_id_excludes_controller_bytes() {
        let id = CStr::from_bytes_with_nul(b"cluster\0").unwrap();
        assert_eq!(copy_cluster_id(id, Some(42)).as_deref(), Some("cluster"));
        let unknown = CStr::from_bytes_with_nul(b"cluster\xff\xff\xff\xff\0").unwrap();
        assert_eq!(copy_cluster_id(unknown, None), None);
        // A nonzero high byte can also be valid UTF-8.
        let extended = CStr::from_bytes_with_nul(b"clusterA\0").unwrap();
        assert_eq!(copy_cluster_id(extended, Some(0x41000000)), None);
    }

    #[test]
    fn rejects_nul_in_acl_filter_strings() {
        for filter in [
            AclBindingFilter {
                resource_name: Some("bad\0topic"),
                ..Default::default()
            },
            AclBindingFilter {
                principal: Some("bad\0principal"),
                ..Default::default()
            },
            AclBindingFilter {
                host: Some("bad\0host"),
                ..Default::default()
            },
        ] {
            assert!(matches!(
                filter.to_native(&mut ErrBuf::new()),
                Err(KafkaError::Nul(_))
            ));
        }
    }

    #[test]
    fn acl_filter_strings_must_fit_the_kafka_wire_length() {
        let max_length = "x".repeat(i16::MAX as usize);
        let oversized = "é".repeat(i16::MAX as usize / 2 + 1);
        let valid = AclBindingFilter {
            resource_name: Some(&max_length),
            principal: Some(&max_length),
            host: Some(&max_length),
            ..Default::default()
        };
        assert!(valid.to_native(&mut ErrBuf::new()).is_ok());

        for (filter, field) in [
            (
                AclBindingFilter {
                    resource_name: Some(&oversized),
                    ..valid
                },
                "resource name",
            ),
            (
                AclBindingFilter {
                    principal: Some(&oversized),
                    ..valid
                },
                "principal",
            ),
            (
                AclBindingFilter {
                    host: Some(&oversized),
                    ..valid
                },
                "host",
            ),
        ] {
            assert!(matches!(
                filter.to_native(&mut ErrBuf::new()),
                Err(KafkaError::AdminOpCreation(message)) if message.contains(field)
            ));
        }
    }

    #[tokio::test]
    async fn describe_requests_honor_request_timeout() {
        // The bound listener reserves a loopback address without answering Kafka requests.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let client: AdminClient<_> = crate::ClientConfig::new()
            .set(
                "bootstrap.servers",
                listener.local_addr().unwrap().to_string(),
            )
            .create()
            .unwrap();
        let opts = AdminOptions::new().request_timeout(Some(std::time::Duration::from_millis(100)));
        let timeout = KafkaError::AdminOp(RDKafkaErrorCode::OperationTimedOut);
        assert_eq!(
            client
                .describe_acls(&AclBindingFilter::default(), &opts)
                .await
                .unwrap_err(),
            timeout
        );
        assert_eq!(client.describe_cluster(&opts).await.unwrap_err(), timeout);
        assert_eq!(
            client.describe_topics(["topic"], &opts).await.unwrap_err(),
            timeout
        );
        for topics in [vec![], vec![""], vec!["invalid\0name"]] {
            assert_ne!(
                client.describe_topics(topics, &opts).await.unwrap_err(),
                timeout
            );
        }
    }
}

//
// Alter configs handling
//

/// The result of an individual AlterConfig operation.
pub type AlterConfigsResult =
    Result<OwnedResourceSpecifier, (OwnedResourceSpecifier, RDKafkaErrorCode)>;

/// Configuration for an AlterConfig operation.
pub struct AlterConfig<'a> {
    /// Identifies the resource to be altered.
    pub specifier: ResourceSpecifier<'a>,
    /// The configuration parameters to be updated.
    pub entries: HashMap<&'a str, &'a str>,
}

impl<'a> AlterConfig<'a> {
    /// Creates a new `AlterConfig`.
    pub fn new(specifier: ResourceSpecifier<'_>) -> AlterConfig<'_> {
        AlterConfig {
            specifier,
            entries: HashMap::new(),
        }
    }

    /// Sets the configuration parameter named `key` to the specified `value`.
    pub fn set(mut self, key: &'a str, value: &'a str) -> AlterConfig<'a> {
        self.entries.insert(key, value);
        self
    }

    fn to_native(&self, err_buf: &mut ErrBuf) -> KafkaResult<NativeConfigResource> {
        let (name, typ) = match self.specifier {
            ResourceSpecifier::Topic(name) => (
                CString::new(name)?,
                RDKafkaResourceType::RD_KAFKA_RESOURCE_TOPIC,
            ),
            ResourceSpecifier::Group(name) => (
                CString::new(name)?,
                RDKafkaResourceType::RD_KAFKA_RESOURCE_GROUP,
            ),
            ResourceSpecifier::Broker(id) => (
                CString::new(format!("{}", id))?,
                RDKafkaResourceType::RD_KAFKA_RESOURCE_BROKER,
            ),
        };
        // N.B.: we wrap config immediately, so that it is destroyed via the
        // NativeNewTopic's Drop implementation if config installation fails.
        let config = unsafe {
            NativeConfigResource::from_ptr(rdsys::rd_kafka_ConfigResource_new(typ, name.as_ptr()))
                .unwrap()
        };
        for (key, val) in &self.entries {
            let key_c = CString::new(*key)?;
            let val_c = CString::new(*val)?;
            let res = unsafe {
                rdsys::rd_kafka_ConfigResource_set_config(
                    config.ptr(),
                    key_c.as_ptr(),
                    val_c.as_ptr(),
                )
            };
            check_rdkafka_invalid_arg(res, err_buf)?;
        }
        Ok(config)
    }
}

/// One resource's incremental configuration changes. Unlisted entries stay unchanged.
#[derive(Debug)]
pub struct IncrementalAlterConfig<'a> {
    /// Resource being changed.
    pub specifier: ResourceSpecifier<'a>,
    /// `Some(value)` is SET; `None` is DELETE.
    pub entries: HashMap<&'a str, Option<&'a str>>,
}

impl<'a> IncrementalAlterConfig<'a> {
    /// Creates an empty incremental configuration request.
    pub fn new(specifier: ResourceSpecifier<'a>) -> Self {
        Self {
            specifier,
            entries: HashMap::new(),
        }
    }

    /// Sets one key without resetting unspecified keys.
    pub fn set(mut self, key: &'a str, value: &'a str) -> Self {
        self.entries.insert(key, Some(value));
        self
    }

    /// Deletes one override, restoring the inherited or default value.
    pub fn delete(mut self, key: &'a str) -> Self {
        self.entries.insert(key, None);
        self
    }

    fn to_native(&self) -> KafkaResult<NativeConfigResource> {
        let (name, typ) = match self.specifier {
            ResourceSpecifier::Topic(name) => (
                CString::new(name)?,
                RDKafkaResourceType::RD_KAFKA_RESOURCE_TOPIC,
            ),
            ResourceSpecifier::Group(name) => (
                CString::new(name)?,
                RDKafkaResourceType::RD_KAFKA_RESOURCE_GROUP,
            ),
            ResourceSpecifier::Broker(id) => (
                CString::new(id.to_string())?,
                RDKafkaResourceType::RD_KAFKA_RESOURCE_BROKER,
            ),
        };
        // SAFETY: `name` is NUL-terminated and the native resource is checked before use.
        let config = unsafe {
            NativeConfigResource::from_ptr(rdsys::rd_kafka_ConfigResource_new(typ, name.as_ptr()))
                .ok_or_else(|| KafkaError::AdminOpCreation("could not create config resource".into()))?
        };
        for (key, value) in &self.entries {
            let key_c = CString::new(*key)?;
            let value_c = value.map(CString::new).transpose()?;
            let value_ptr = value_c
                .as_ref()
                .map_or(std::ptr::null(), |value| value.as_ptr());
            let operation = if value.is_some() {
                rd_kafka_AlterConfigOpType_t::RD_KAFKA_ALTER_CONFIG_OP_TYPE_SET
            } else {
                rd_kafka_AlterConfigOpType_t::RD_KAFKA_ALTER_CONFIG_OP_TYPE_DELETE
            };
            // SAFETY: all strings remain valid during this synchronous request construction.
            // An error object, when present, is owned by the Rust wrapper and destroyed on drop.
            let error = unsafe {
                RDKafkaError::from_ptr(rdsys::rd_kafka_ConfigResource_add_incremental_config(
                    config.ptr(),
                    key_c.as_ptr(),
                    operation,
                    value_ptr,
                ))
            };
            if error.is_error() {
                return Err(KafkaError::AdminOpCreation(error.to_string()));
            }
        }
        Ok(config)
    }
}

struct IncrementalAlterConfigsFuture {
    rx: oneshot::Receiver<NativeEvent>,
}

impl Future for IncrementalAlterConfigsFuture {
    type Output = KafkaResult<Vec<AlterConfigsResult>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let event = ready!(self.rx.poll_unpin(cx)).map_err(|_| KafkaError::Canceled)?;
        event.check_error()?;
        // SAFETY: the event is live; the accessor returns null for an incorrect event type.
        let result = unsafe { rdsys::rd_kafka_event_IncrementalAlterConfigs_result(event.ptr()) };
        if result.is_null() {
            // SAFETY: a valid event can report its native type.
            let typ = unsafe { rdsys::rd_kafka_event_type(event.ptr()) };
            return Poll::Ready(Err(KafkaError::AdminOpCreation(format!(
                "incremental alter configs received response of incorrect type ({typ})"
            ))));
        }
        let mut count = 0;
        // SAFETY: `result` remains alive for this entire owned-result conversion.
        let resources =
            unsafe { rdsys::rd_kafka_IncrementalAlterConfigs_result_resources(result, &mut count) };
        let mut output = Vec::with_capacity(count);
        for index in 0..count {
            // SAFETY: the native result exposes exactly `count` resource pointers.
            let resource = unsafe { *resources.add(index) };
            let specifier = extract_config_specifier(resource)?;
            // SAFETY: `resource` is from a completed response.
            let error = unsafe { rdsys::rd_kafka_ConfigResource_error(resource) };
            if error.is_error() {
                output.push(Err((specifier, error.into())));
            } else {
                output.push(Ok(specifier));
            }
        }
        Poll::Ready(Ok(output))
    }
}

#[cfg(test)]
mod incremental_config_tests {
    use super::*;

    #[test]
    fn rejects_nul_in_resource_keys_and_values() {
        let configs = [
            IncrementalAlterConfig::new(ResourceSpecifier::Topic("bad\0topic")),
            IncrementalAlterConfig::new(ResourceSpecifier::Topic("events"))
                .set("retention\0.ms", "-1"),
            IncrementalAlterConfig::new(ResourceSpecifier::Topic("events"))
                .set("retention.ms", "-1\0"),
            IncrementalAlterConfig::new(ResourceSpecifier::Topic("events"))
                .delete("retention\0.ms"),
        ];
        for config in configs {
            assert!(matches!(config.to_native(), Err(KafkaError::Nul(_))));
        }
    }
}

struct AlterConfigsFuture {
    rx: oneshot::Receiver<NativeEvent>,
}

impl Future for AlterConfigsFuture {
    type Output = KafkaResult<Vec<AlterConfigsResult>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let event = ready!(self.rx.poll_unpin(cx)).map_err(|_| KafkaError::Canceled)?;
        event.check_error()?;
        let res = unsafe { rdsys::rd_kafka_event_AlterConfigs_result(event.ptr()) };
        if res.is_null() {
            let typ = unsafe { rdsys::rd_kafka_event_type(event.ptr()) };
            return Poll::Ready(Err(KafkaError::AdminOpCreation(format!(
                "alter configs request received response of incorrect type ({})",
                typ
            ))));
        }
        let mut n = 0;
        let resources = unsafe { rdsys::rd_kafka_AlterConfigs_result_resources(res, &mut n) };
        let mut out = Vec::with_capacity(n);
        for i in 0..n {
            let resource = unsafe { *resources.add(i) };
            let specifier = extract_config_specifier(resource)?;
            out.push(Ok(specifier));
        }
        Poll::Ready(Ok(out))
    }
}
