//! Test data consumption using low level consumers.

use std::collections::HashMap;
use std::convert::TryInto;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use rdkafka::consumer::{BaseConsumer, Consumer, ConsumerContext};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use rdkafka::util::{current_time_millis, Timeout};
use rdkafka::{ClientConfig, Message, Timestamp};

use crate::utils::*;

mod utils;

fn create_base_consumer(
    group_id: &str,
    config_overrides: Option<HashMap<&str, &str>>,
) -> BaseConsumer<ConsumerTestContext> {
    consumer_config(group_id, config_overrides)
        .create_with_context(ConsumerTestContext { _n: 64 })
        .expect("Consumer creation failed")
}

// Seeking should allow replaying messages and skipping messages.
#[tokio::test]
async fn test_produce_consume_seek() {
    let _r = env_logger::try_init();

    let topic_name = rand_test_topic("test_produce_consume_seek");
    populate_topic(&topic_name, 5, &value_fn, &key_fn, Some(0), None).await;
    let consumer = create_base_consumer(&rand_test_group(), None);
    consumer.subscribe(&[topic_name.as_str()]).unwrap();

    for (i, message) in consumer.iter().take(3).enumerate() {
        match message {
            Ok(message) => assert_eq!(dbg!(message.offset()), i as i64),
            Err(e) => panic!("Error receiving message: {:?}", e),
        }
    }

    consumer
        .seek(&topic_name, 0, Offset::Offset(1), None)
        .unwrap();

    for (i, message) in consumer.iter().take(3).enumerate() {
        match message {
            Ok(message) => assert_eq!(message.offset(), i as i64 + 1),
            Err(e) => panic!("Error receiving message: {:?}", e),
        }
    }

    consumer
        .seek(&topic_name, 0, Offset::OffsetTail(3), None)
        .unwrap();

    for (i, message) in consumer.iter().take(2).enumerate() {
        match message {
            Ok(message) => assert_eq!(message.offset(), i as i64 + 2),
            Err(e) => panic!("Error receiving message: {:?}", e),
        }
    }

    consumer.seek(&topic_name, 0, Offset::End, None).unwrap();

    ensure_empty(&consumer, "There should be no messages left");

    // Validate that unrepresentable offsets are rejected.
    match consumer.seek(&topic_name, 0, Offset::Offset(-1), None) {
        Err(KafkaError::Seek(s)) => assert_eq!(s, "Local: Unrepresentable offset"),
        bad => panic!("unexpected return from invalid seek: {:?}", bad),
    }
    let mut tpl = TopicPartitionList::new();
    match tpl.add_partition_offset(&topic_name, 0, Offset::OffsetTail(-1)) {
        Err(KafkaError::SetPartitionOffset(RDKafkaErrorCode::InvalidArgument)) => (),
        bad => panic!(
            "unexpected return from invalid add_partition_offset: {:?}",
            bad
        ),
    }
    match tpl.set_all_offsets(Offset::OffsetTail(-1)) {
        Err(KafkaError::SetPartitionOffset(RDKafkaErrorCode::InvalidArgument)) => (),
        bad => panic!(
            "unexpected return from invalid add_partition_offset: {:?}",
            bad
        ),
    }
}

// Seeking should allow replaying messages and skipping messages.
#[tokio::test]
async fn test_produce_consume_seek_partitions() {
    let _r = env_logger::try_init();

    let topic_name = rand_test_topic("test_produce_consume_seek_partitions");
    populate_topic(&topic_name, 30, &value_fn, &key_fn, None, None).await;

    let consumer = create_base_consumer(&rand_test_group(), None);
    consumer.subscribe(&[topic_name.as_str()]).unwrap();

    let mut partition_offset_map = HashMap::new();
    for message in consumer.iter().take(30) {
        match message {
            Ok(m) => {
                let offset = partition_offset_map.entry(m.partition()).or_insert(0);
                assert_eq!(m.offset(), *offset);
                *offset += 1;
            }
            Err(e) => panic!("Error receiving message: {:?}", e),
        }
    }

    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(&topic_name, 0, Offset::Beginning)
        .unwrap();
    tpl.add_partition_offset(&topic_name, 1, Offset::End)
        .unwrap();
    tpl.add_partition_offset(&topic_name, 2, Offset::Offset(2))
        .unwrap();

    let r_tpl = consumer.seek_partitions(tpl, None).unwrap();
    assert_eq!(r_tpl.elements().len(), 3);
    for tpe in r_tpl.elements().iter() {
        assert!(tpe.error().is_ok());
    }

    let msg_cnt_p0 = partition_offset_map.get(&0).unwrap();
    let msg_cnt_p2 = partition_offset_map.get(&2).unwrap();
    let total_msgs_to_read = msg_cnt_p0 + (msg_cnt_p2 - 2);
    let mut poffset_map = HashMap::new();
    for message in consumer.iter().take(total_msgs_to_read.try_into().unwrap()) {
        match message {
            Ok(m) => {
                let offset = poffset_map.entry(m.partition()).or_insert(0);
                if m.partition() == 0 {
                    assert_eq!(m.offset(), *offset);
                } else if m.partition() == 2 {
                    assert_eq!(m.offset(), *offset + 2);
                } else if m.partition() == 1 {
                    panic!("Unexpected message from partition 1")
                }
                *offset += 1;
            }
            Err(e) => panic!("Error receiving message: {:?}", e),
        }
    }
    assert_eq!(msg_cnt_p0, poffset_map.get(&0).unwrap());
    assert_eq!(msg_cnt_p2 - 2, *poffset_map.get(&2).unwrap());
}

// All produced messages should be consumed.
#[tokio::test]
async fn test_produce_consume_iter() {
    let _r = env_logger::try_init();

    let start_time = current_time_millis();
    let topic_name = rand_test_topic("test_produce_consume_iter");
    let message_map = populate_topic(&topic_name, 100, &value_fn, &key_fn, None, None).await;
    let consumer = create_base_consumer(&rand_test_group(), None);
    consumer.subscribe(&[topic_name.as_str()]).unwrap();

    for message in consumer.iter().take(100) {
        match message {
            Ok(m) => {
                let id = message_map[&(m.partition(), m.offset())];
                match m.timestamp() {
                    Timestamp::CreateTime(timestamp) => assert!(timestamp >= start_time),
                    _ => panic!("Expected createtime for message timestamp"),
                };
                assert_eq!(m.payload_view::<str>().unwrap().unwrap(), value_fn(id));
                assert_eq!(m.key_view::<str>().unwrap().unwrap(), key_fn(id));
                assert_eq!(m.topic(), topic_name.as_str());
            }
            Err(e) => panic!("Error receiving message: {:?}", e),
        }
    }
}

fn ensure_empty<C: ConsumerContext>(consumer: &BaseConsumer<C>, err_msg: &str) {
    const MAX_TRY_TIME: Duration = Duration::from_secs(2);
    let start = Instant::now();
    while start.elapsed() < MAX_TRY_TIME {
        assert!(consumer.poll(MAX_TRY_TIME).is_none(), "{}", err_msg);
    }
}

#[tokio::test]
async fn test_pause_resume_consumer_iter() {
    const PAUSE_COUNT: i32 = 3;
    const MESSAGE_COUNT: i32 = 300;
    const MESSAGES_PER_PAUSE: i32 = MESSAGE_COUNT / PAUSE_COUNT;

    let _r = env_logger::try_init();

    let topic_name = rand_test_topic("test_pause_resume_consumer_iter");
    populate_topic(
        &topic_name,
        MESSAGE_COUNT,
        &value_fn,
        &key_fn,
        Some(0),
        None,
    )
    .await;
    let group_id = rand_test_group();
    let consumer = create_base_consumer(&group_id, None);
    consumer.subscribe(&[topic_name.as_str()]).unwrap();

    for _ in 0..PAUSE_COUNT {
        let mut num_taken = 0;
        for message in consumer.iter().take(MESSAGES_PER_PAUSE as usize) {
            message.unwrap();
            num_taken += 1;
        }
        assert_eq!(num_taken, MESSAGES_PER_PAUSE);

        let partitions = consumer.assignment().unwrap();
        assert!(partitions.count() > 0);
        consumer.pause(&partitions).unwrap();

        ensure_empty(
            &consumer,
            "Partition is paused - we should not receive anything",
        );

        consumer.resume(&partitions).unwrap();
    }

    ensure_empty(&consumer, "There should be no messages left");
}

#[tokio::test]
async fn test_consume_partition_order() {
    let _r = env_logger::try_init();

    let topic_name = rand_test_topic("test_consume_partition_order");
    populate_topic(&topic_name, 4, &value_fn, &key_fn, Some(0), None).await;
    populate_topic(&topic_name, 4, &value_fn, &key_fn, Some(1), None).await;
    populate_topic(&topic_name, 4, &value_fn, &key_fn, Some(2), None).await;

    // Using partition queues should allow us to consume the partitions
    // in a round-robin fashion.
    {
        let consumer = Arc::new(create_base_consumer(&rand_test_group(), None));
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset(&topic_name, 0, Offset::Beginning)
            .unwrap();
        tpl.add_partition_offset(&topic_name, 1, Offset::Beginning)
            .unwrap();
        tpl.add_partition_offset(&topic_name, 2, Offset::Beginning)
            .unwrap();
        consumer.assign(&tpl).unwrap();

        let partition_queues: Vec<_> = (0..3)
            .map(|i| consumer.split_partition_queue(&topic_name, i).unwrap())
            .collect();

        for _ in 0..4 {
            let main_message = consumer.poll(Timeout::After(Duration::from_secs(0)));
            assert!(main_message.is_none());

            for (i, queue) in partition_queues.iter().enumerate() {
                let queue_message = queue.poll(Timeout::Never).unwrap().unwrap();
                assert_eq!(queue_message.partition(), i as i32);
            }
        }
    }

    // When not all partitions have been split into separate queues, the
    // unsplit partitions should still be accessible via the main queue.
    {
        let consumer = Arc::new(create_base_consumer(&rand_test_group(), None));
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset(&topic_name, 0, Offset::Beginning)
            .unwrap();
        tpl.add_partition_offset(&topic_name, 1, Offset::Beginning)
            .unwrap();
        tpl.add_partition_offset(&topic_name, 2, Offset::Beginning)
            .unwrap();
        consumer.assign(&tpl).unwrap();

        let partition1 = consumer.split_partition_queue(&topic_name, 1).unwrap();

        let mut i = 0;
        while i < 12 {
            if let Some(m) = consumer.poll(Timeout::After(Duration::from_secs(0))) {
                // retry on transient errors until we get a message
                let m = match m {
                    Err(KafkaError::MessageConsumption(
                        RDKafkaErrorCode::BrokerTransportFailure,
                    ))
                    | Err(KafkaError::MessageConsumption(RDKafkaErrorCode::AllBrokersDown))
                    | Err(KafkaError::MessageConsumption(RDKafkaErrorCode::OperationTimedOut)) => {
                        continue;
                    }
                    Err(err) => {
                        panic!("Unexpected error receiving message: {:?}", err);
                    }
                    Ok(m) => m,
                };
                let partition = m.partition();
                assert!(partition == 0 || partition == 2);
                i += 1;
            }

            if let Some(m) = partition1.poll(Timeout::After(Duration::from_secs(0))) {
                // retry on transient errors until we get a message
                let m = match m {
                    Err(KafkaError::MessageConsumption(
                        RDKafkaErrorCode::BrokerTransportFailure,
                    ))
                    | Err(KafkaError::MessageConsumption(RDKafkaErrorCode::AllBrokersDown))
                    | Err(KafkaError::MessageConsumption(RDKafkaErrorCode::OperationTimedOut)) => {
                        continue;
                    }
                    Err(err) => {
                        panic!("Unexpected error receiving message: {:?}", err);
                    }
                    Ok(m) => m,
                };
                assert_eq!(m.partition(), 1);
                i += 1;
            }
        }
    }

    // Sending the queue to another thread that is likely to outlive the
    // original thread should work. This is not idiomatic, as the consumer
    // should be continuously polled to serve callbacks, but it should not panic
    // or result in memory unsafety, etc.
    {
        let consumer = Arc::new(create_base_consumer(&rand_test_group(), None));
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset(&topic_name, 0, Offset::Beginning)
            .unwrap();
        consumer.assign(&tpl).unwrap();
        let queue = consumer.split_partition_queue(&topic_name, 0).unwrap();

        let worker = thread::spawn(move || {
            for _ in 0..4 {
                let queue_message = queue.poll(Timeout::Never).unwrap().unwrap();
                assert_eq!(queue_message.partition(), 0);
            }
        });

        consumer.poll(Duration::from_secs(0));
        drop(consumer);
        worker.join().unwrap();
    }
}

#[tokio::test]
async fn test_produce_consume_message_queue_nonempty_callback() {
    let _r = env_logger::try_init();

    let topic_name = rand_test_topic("test_produce_consume_message_queue_nonempty_callback");

    create_topic(&topic_name, 1).await;

    let consumer: BaseConsumer<_> = consumer_config(&rand_test_group(), None)
        .create_with_context(ConsumerTestContext { _n: 64 })
        .expect("Consumer creation failed");
    let consumer = Arc::new(consumer);

    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(&topic_name, 0, Offset::Beginning)
        .unwrap();
    consumer.assign(&tpl).unwrap();

    let wakeups = Arc::new(AtomicUsize::new(0));
    let mut queue = consumer.split_partition_queue(&topic_name, 0).unwrap();
    queue.set_nonempty_callback({
        let wakeups = wakeups.clone();
        move || {
            wakeups.fetch_add(1, Ordering::SeqCst);
        }
    });

    let wait_for_wakeups = |target| {
        let start = Instant::now();
        let timeout = Duration::from_secs(15);
        loop {
            let w = wakeups.load(Ordering::SeqCst);
            match w.cmp(&target) {
                std::cmp::Ordering::Equal => break,
                std::cmp::Ordering::Greater => panic!("wakeups {} exceeds target {}", w, target),
                std::cmp::Ordering::Less => (),
            };
            thread::sleep(Duration::from_millis(100));
            if start.elapsed() > timeout {
                panic!("timeout exceeded while waiting for wakeup");
            }
        }
    };

    // Initiate connection.
    assert!(consumer.poll(Duration::from_secs(0)).is_none());

    // Expect no wakeups for 1s.
    thread::sleep(Duration::from_secs(1));
    assert_eq!(wakeups.load(Ordering::SeqCst), 0);

    // Verify there are no messages waiting.
    assert!(consumer.poll(Duration::from_secs(0)).is_none());
    assert!(queue.poll(Duration::from_secs(0)).is_none());

    // Populate the topic, and expect a wakeup notifying us of the new messages.
    populate_topic(&topic_name, 2, &value_fn, &key_fn, None, None).await;
    wait_for_wakeups(1);

    // Read one of the messages.
    assert!(queue.poll(Duration::from_secs(0)).is_some());

    // Add more messages to the topic. Expect no additional wakeups, as the
    // queue is not fully drained, for 1s.
    populate_topic(&topic_name, 2, &value_fn, &key_fn, None, None).await;
    thread::sleep(Duration::from_secs(1));
    assert_eq!(wakeups.load(Ordering::SeqCst), 1);

    // Drain the queue.
    assert!(queue.poll(None).is_some());
    assert!(queue.poll(None).is_some());
    assert!(queue.poll(None).is_some());

    // Expect no additional wakeups for 1s.
    thread::sleep(Duration::from_secs(1));
    assert_eq!(wakeups.load(Ordering::SeqCst), 1);

    // Add another message, and expect a wakeup.
    populate_topic(&topic_name, 1, &value_fn, &key_fn, None, None).await;
    wait_for_wakeups(2);

    // Expect no additional wakeups for 1s.
    thread::sleep(Duration::from_secs(1));
    assert_eq!(wakeups.load(Ordering::SeqCst), 2);

    // Disable the queue and add another message.
    queue.set_nonempty_callback(|| ());
    populate_topic(&topic_name, 1, &value_fn, &key_fn, None, None).await;

    // Expect no additional wakeups for 1s.
    thread::sleep(Duration::from_secs(1));
    assert_eq!(wakeups.load(Ordering::SeqCst), 2);
}

//TODO: adjust the test to work, today set_nonempty_callback param is never called.
// The test is disabled for now, as it is not working.
// #[tokio::test]
// async fn test_produce_consume_consumer_nonempty_callback() {
//     let _r = env_logger::try_init();

//     let topic_name = rand_test_topic("test_produce_consume_consumer_nonempty_callback");

//     create_topic(&topic_name, 1).await;

//     // Turn off statistics to prevent interference with the wakeups counter.
//     let mut config_overrides = HashMap::new();
//     config_overrides.insert("statistics.interval.ms", "0");

//     let mut consumer: BaseConsumer<_> = consumer_config(&rand_test_group(), Some(config_overrides))
//         .create_with_context(ConsumerTestContext { _n: 64 })
//         .expect("Consumer creation failed");

//     let mut tpl = TopicPartitionList::new();
//     tpl.add_partition_offset(&topic_name, 0, Offset::Beginning)
//         .unwrap();
//     consumer.assign(&tpl).unwrap();

//     let wakeups = Arc::new(AtomicUsize::new(0));
//     consumer.set_nonempty_callback({
//         let wakeups = wakeups.clone();
//         move || {
//             print!("Setting nonempty callback");
//             wakeups.fetch_add(1, Ordering::SeqCst);
//         }
//     });

//     let wait_for_wakeups = |target| {
//         let start = Instant::now();
//         let timeout = Duration::from_secs(15);
//         loop {
//             let w = wakeups.load(Ordering::SeqCst);
//             match w.cmp(&target) {
//                 std::cmp::Ordering::Equal => break,
//                 std::cmp::Ordering::Greater => panic!("wakeups {} exceeds target {}", w, target),
//                 std::cmp::Ordering::Less => (),
//             };
//             thread::sleep(Duration::from_millis(100));
//             if start.elapsed() > timeout {
//                 panic!("timeout exceeded while waiting for wakeup");
//             }
//         }
//     };

//     // Initiate connection.
//     assert!(consumer.poll(Duration::from_secs(0)).is_none());

//     // Expect no wakeups for 1s.
//     thread::sleep(Duration::from_secs(1));
//     assert_eq!(wakeups.load(Ordering::SeqCst), 0);

//     // Verify there are no messages waiting.
//     assert!(consumer.poll(Duration::from_secs(0)).is_none());

//     // Populate the topic, and expect a wakeup notifying us of the new messages.
//     populate_topic(&topic_name, 2, &value_fn, &key_fn, None, None).await;
//     wait_for_wakeups(1);

//     // Read one of the messages.
//     assert!(consumer.poll(Duration::from_secs(0)).is_some());

//     // Add more messages to the topic. Expect no additional wakeups, as the
//     // queue is not fully drained, for 1s.
//     populate_topic(&topic_name, 2, &value_fn, &key_fn, None, None).await;
//     thread::sleep(Duration::from_secs(1));
//     assert_eq!(wakeups.load(Ordering::SeqCst), 1);

//     // Drain the queue.
//     assert!(consumer.poll(None).is_some());
//     assert!(consumer.poll(None).is_some());
//     assert!(consumer.poll(None).is_some());

//     // Expect no additional wakeups for 1s.
//     thread::sleep(Duration::from_secs(1));
//     assert_eq!(wakeups.load(Ordering::SeqCst), 1);

//     // Add another message, and expect a wakeup.
//     populate_topic(&topic_name, 1, &value_fn, &key_fn, None, None).await;
//     wait_for_wakeups(2);

//     // Expect no additional wakeups for 1s.
//     thread::sleep(Duration::from_secs(1));
//     assert_eq!(wakeups.load(Ordering::SeqCst), 2);

//     // Disable the queue and add another message.
//     consumer.set_nonempty_callback(|| ());
//     populate_topic(&topic_name, 1, &value_fn, &key_fn, None, None).await;

//     // Expect no additional wakeups for 1s.
//     thread::sleep(Duration::from_secs(1));
//     assert_eq!(wakeups.load(Ordering::SeqCst), 2);
// }

#[tokio::test]
async fn test_invalid_consumer_position() {
    // Regression test for #360, in which calling `position` on a consumer which
    // does not have a `group.id` configured segfaulted.
    let consumer: BaseConsumer = ClientConfig::new().create().unwrap();
    assert_eq!(
        consumer.position(),
        Err(KafkaError::MetadataFetch(RDKafkaErrorCode::UnknownGroup))
    );
}

#[test]
fn committed_offsets_preserve_embedded_nul_metadata() -> Result<(), KafkaError> {
    let cluster = rdkafka::mocking::MockCluster::new(1)?;
    cluster.create_topic("events", 1, 1)?;
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", cluster.bootstrap_servers())
        .set("group.id", "orders")
        .set("enable.auto.commit", "false")
        .create()?;

    for metadata in ["", "abc", "abc\0checkpoint"] {
        let mut offsets = TopicPartitionList::new();
        let mut entry = offsets.add_partition("events", 0);
        entry.set_offset(Offset::Offset(42))?;
        entry.set_metadata(metadata);
        consumer.commit(&offsets, rdkafka::consumer::CommitMode::Sync)?;

        let mut requested = TopicPartitionList::new();
        requested.add_partition("events", 0);
        let committed = consumer.committed_offsets(requested, Duration::from_secs(5))?;
        let entry = committed.find_partition("events", 0).unwrap();
        assert_eq!(entry.offset(), Offset::Offset(42));
        assert!(entry.metadata_bytes() == metadata.as_bytes());
    }
    Ok(())
}

#[tokio::test]
async fn try_headers_handles_absent_undecodable_and_shared_headers() -> Result<(), KafkaError> {
    use rdkafka::message::{Header, Headers, OwnedHeaders};
    use rdkafka::producer::{FutureProducer, FutureRecord};

    let cluster = rdkafka::mocking::MockCluster::new(1)?;
    cluster.create_topic("headers", 1, 1)?;
    let mut config = ClientConfig::new();
    config.set("bootstrap.servers", cluster.bootstrap_servers());
    let producer: FutureProducer = config.create()?;
    // The bundled librdkafka decoder rejects counts above 100,000.
    let make_headers = |count| {
        let mut headers = OwnedHeaders::new_with_capacity(count);
        for _ in 0..count {
            headers = headers.insert(Header {
                key: "h",
                value: Some(""),
            });
        }
        headers
    };
    let timeout = Duration::from_secs(10);
    for headers in [
        None,
        Some(make_headers(100_001)),
        Some(make_headers(10_000)),
    ] {
        let mut record = FutureRecord::<(), _>::to("headers")
            .partition(0)
            .payload("value");
        record.headers = headers;
        producer
            .send(record, timeout)
            .await
            .map_err(|(err, _)| err)?;
    }
    let consumer: BaseConsumer = config.set("group.id", "headers").create()?;
    let mut assignment = TopicPartitionList::new();
    assignment.add_partition_offset("headers", 0, Offset::Beginning)?;
    consumer.assign(&assignment)?;
    let first = consumer.poll(timeout).expect("missing first record")?;
    assert!(first.try_headers()?.is_none());

    // Rust header keys are &str, so use the native API to supply a bad
    // second name after a valid one.
    // SAFETY: first is unshared with no outstanding header borrows. The
    // message takes ownership of the list and header_add copies each key.
    unsafe {
        let list = rdkafka_sys::rd_kafka_headers_new(2);
        rdkafka_sys::rd_kafka_message_set_headers(first.ptr(), list);
        for key in [b"h", b"\xff"] {
            let status =
                rdkafka_sys::rd_kafka_header_add(list, key.as_ptr().cast(), 1, std::ptr::null(), 0);
            assert_eq!(
                status,
                rdkafka_sys::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR
            );
        }
    }
    assert!(matches!(
        first.try_headers(),
        Err(KafkaError::MessageConsumption(RDKafkaErrorCode::BadMessage))
    ));

    let second = consumer.poll(timeout).expect("missing second record")?;
    assert!(matches!(
        second.try_headers(),
        Err(KafkaError::MessageConsumption(RDKafkaErrorCode::BadMessage))
    ));
    assert!(second.headers().is_none());

    // A large list widens the window for concurrent first reads. Both APIs
    // must borrow the same key storage from a single native decode.
    let third = consumer.poll(timeout).expect("missing third record")?;
    let barrier = std::sync::Barrier::new(2);
    thread::scope(|scope| {
        let reader = scope.spawn(|| {
            barrier.wait();
            third.headers().unwrap().get(0).key
        });
        barrier.wait();
        let headers = third.try_headers().unwrap().unwrap();
        assert_eq!(headers.count(), 10_000);
        let key = headers.get(0).key;
        assert_eq!(key, "h");
        assert!(std::ptr::eq(key, reader.join().unwrap()));
    });
    Ok(())
}
