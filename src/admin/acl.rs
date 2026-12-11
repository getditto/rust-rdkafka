//! Access control list queries.

use std::ffi::{c_char, CStr, CString};
use std::future::Future;
use std::{ptr, slice};

use rdkafka_sys as rdsys;

use super::{AdminClient, AdminOptions};
use crate::client::ClientContext;
use crate::error::{KafkaError, KafkaResult};
use crate::util::{ErrBuf, KafkaDrop, NativePtr};

macro_rules! acl_enum {
    (
        $(#[$enum_doc:meta])*
        pub enum $rust:ident: $native:ident {
            $( $(#[$variant_doc:meta])* $variant:ident = $value:ident, )+
        }
    ) => {
        $(#[$enum_doc])*
        #[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
        #[non_exhaustive]
        pub enum $rust {
            $( $(#[$variant_doc])* $variant, )+
        }

        impl From<$rust> for rdsys::$native {
            fn from(value: $rust) -> Self {
                match value {
                    $( $rust::$variant => Self::$value, )+
                }
            }
        }

        impl From<rdsys::$native> for $rust {
            fn from(value: rdsys::$native) -> Self {
                match value {
                    $( rdsys::$native::$value => Self::$variant, )+
                    _ => Self::Unknown,
                }
            }
        }
    };
}

acl_enum! {
    /// A Kafka resource type used in an ACL.
    pub enum AclResourceType: rd_kafka_ResourceType_t {
        /// An unrecognized resource type.
        Unknown = RD_KAFKA_RESOURCE_UNKNOWN,
        /// Any resource type, when filtering.
        Any = RD_KAFKA_RESOURCE_ANY,
        /// A topic.
        Topic = RD_KAFKA_RESOURCE_TOPIC,
        /// A consumer group.
        Group = RD_KAFKA_RESOURCE_GROUP,
        /// The Kafka cluster.
        Cluster = RD_KAFKA_RESOURCE_BROKER,
        /// A transactional ID.
        TransactionalId = RD_KAFKA_RESOURCE_TRANSACTIONAL_ID,
    }
}

acl_enum! {
    /// How an ACL resource name matches Kafka resources.
    pub enum AclResourcePatternType: rd_kafka_ResourcePatternType_t {
        /// An unrecognized pattern type.
        Unknown = RD_KAFKA_RESOURCE_PATTERN_UNKNOWN,
        /// Any pattern type, when filtering.
        Any = RD_KAFKA_RESOURCE_PATTERN_ANY,
        /// Match ACLs that apply to the named resource, including literal,
        /// wildcard, and prefixed ACLs. Used only in filters.
        Match = RD_KAFKA_RESOURCE_PATTERN_MATCH,
        /// A literal resource name or the wildcard name `*`.
        Literal = RD_KAFKA_RESOURCE_PATTERN_LITERAL,
        /// A resource name prefix.
        Prefixed = RD_KAFKA_RESOURCE_PATTERN_PREFIXED,
    }
}

acl_enum! {
    /// A Kafka operation controlled by an ACL.
    pub enum AclOperation: rd_kafka_AclOperation_t {
        /// An unrecognized operation.
        Unknown = RD_KAFKA_ACL_OPERATION_UNKNOWN,
        /// Any operation, when filtering.
        Any = RD_KAFKA_ACL_OPERATION_ANY,
        /// All operations.
        All = RD_KAFKA_ACL_OPERATION_ALL,
        /// Read data.
        Read = RD_KAFKA_ACL_OPERATION_READ,
        /// Write data.
        Write = RD_KAFKA_ACL_OPERATION_WRITE,
        /// Create a resource.
        Create = RD_KAFKA_ACL_OPERATION_CREATE,
        /// Delete a resource or its records.
        Delete = RD_KAFKA_ACL_OPERATION_DELETE,
        /// Alter a resource.
        Alter = RD_KAFKA_ACL_OPERATION_ALTER,
        /// Describe a resource.
        Describe = RD_KAFKA_ACL_OPERATION_DESCRIBE,
        /// Perform a broker cluster action.
        ClusterAction = RD_KAFKA_ACL_OPERATION_CLUSTER_ACTION,
        /// Describe resource configurations.
        DescribeConfigs = RD_KAFKA_ACL_OPERATION_DESCRIBE_CONFIGS,
        /// Alter resource configurations.
        AlterConfigs = RD_KAFKA_ACL_OPERATION_ALTER_CONFIGS,
        /// Write records idempotently.
        IdempotentWrite = RD_KAFKA_ACL_OPERATION_IDEMPOTENT_WRITE,
    }
}

acl_enum! {
    /// Whether a Kafka ACL allows or denies an operation.
    pub enum AclPermissionType: rd_kafka_AclPermissionType_t {
        /// An unrecognized permission.
        Unknown = RD_KAFKA_ACL_PERMISSION_TYPE_UNKNOWN,
        /// Any permission, when filtering.
        Any = RD_KAFKA_ACL_PERMISSION_TYPE_ANY,
        /// Deny the operation.
        Deny = RD_KAFKA_ACL_PERMISSION_TYPE_DENY,
        /// Allow the operation.
        Allow = RD_KAFKA_ACL_PERMISSION_TYPE_ALLOW,
    }
}

/// Criteria for retrieving ACLs. The default filter matches every ACL.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AclBindingFilter<'a> {
    /// The resource type, or `Any`.
    pub resource_type: AclResourceType,
    /// The resource name, or `None` for any name.
    pub resource_name: Option<&'a str>,
    /// The resource pattern, or `Any`.
    pub pattern_type: AclResourcePatternType,
    /// The Kafka principal, or `None` for any principal.
    pub principal: Option<&'a str>,
    /// The host, or `None` for any host.
    pub host: Option<&'a str>,
    /// The operation, or `Any`.
    pub operation: AclOperation,
    /// The permission, or `Any`.
    pub permission_type: AclPermissionType,
}

impl Default for AclBindingFilter<'_> {
    fn default() -> Self {
        Self {
            resource_type: AclResourceType::Any,
            resource_name: None,
            pattern_type: AclResourcePatternType::Any,
            principal: None,
            host: None,
            operation: AclOperation::Any,
            permission_type: AclPermissionType::Any,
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

impl AclBindingFilter<'_> {
    fn to_native(self, err_buf: &mut ErrBuf) -> KafkaResult<NativeAclBinding> {
        let resource_name = self.resource_name.map(CString::new).transpose()?;
        let principal = self.principal.map(CString::new).transpose()?;
        let host = self.host.map(CString::new).transpose()?;
        let as_ptr = |value: &Option<CString>| value.as_deref().map_or(ptr::null(), CStr::as_ptr);
        // SAFETY: the optional strings and error buffer live through the call.
        // librdkafka copies the strings and returns an owned filter on success.
        unsafe {
            NativeAclBinding::from_ptr(rdsys::rd_kafka_AclBindingFilter_new(
                self.resource_type.into(),
                as_ptr(&resource_name),
                self.pattern_type.into(),
                as_ptr(&principal),
                as_ptr(&host),
                self.operation.into(),
                self.permission_type.into(),
                err_buf.as_mut_ptr(),
                err_buf.capacity(),
            ))
        }
        .ok_or_else(|| KafkaError::AdminOpCreation(err_buf.to_string()))
    }
}

impl<C: ClientContext> AdminClient<C> {
    /// Retrieves ACLs that match the supplied filter.
    ///
    /// Use [`AclResourcePatternType::Match`] with a resource name to find ACLs
    /// that apply to that resource, including wildcard and prefix rules.
    /// The returned bindings own their data independently of the client.
    ///
    /// With the bundled librdkafka revision, a broker rejection can appear as
    /// an empty list. Use this API with an ACL-enabled broker and a client that
    /// has Cluster Describe permission. An empty list alone does not establish
    /// that the broker authorized the request.
    pub fn describe_acls(
        &self,
        filter: &AclBindingFilter<'_>,
        opts: &AdminOptions,
    ) -> impl Future<Output = KafkaResult<Vec<AclBinding>>> {
        let rx = (|| {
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
            Ok::<_, KafkaError>(rx)
        })();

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
                resource_type: rdsys::rd_kafka_AclBinding_restype(binding).into(),
                resource_name: acl_string(rdsys::rd_kafka_AclBinding_name(binding), "name")?,
                pattern_type: rdsys::rd_kafka_AclBinding_resource_pattern_type(binding).into(),
                principal: acl_string(rdsys::rd_kafka_AclBinding_principal(binding), "principal")?,
                host: acl_string(rdsys::rd_kafka_AclBinding_host(binding), "host")?,
                operation: rdsys::rd_kafka_AclBinding_operation(binding).into(),
                permission_type: rdsys::rd_kafka_AclBinding_permission_type(binding).into(),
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
mod tests {
    use super::*;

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

    #[tokio::test]
    async fn describe_acls_honors_request_timeout() {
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
        let result = client
            .describe_acls(&AclBindingFilter::default(), &opts)
            .await;
        assert_eq!(
            result,
            Err(KafkaError::AdminOp(
                rdsys::types::RDKafkaErrorCode::OperationTimedOut
            ))
        );
    }
}
