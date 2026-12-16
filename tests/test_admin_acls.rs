//! This test adds a wildcard ACL. Use a Kafka broker isolated from other workloads.

use std::env;
use std::process::Command;
use std::time::Duration;

use rdkafka::admin::{AclBindingFilter, AclOperation, AclResourceType, AdminClient, AdminOptions};
use rdkafka::client::DefaultClientContext;
use rdkafka::ClientConfig;

fn admin(bootstrap: &str) -> AdminClient<DefaultClientContext> {
    ClientConfig::new()
        .set("bootstrap.servers", bootstrap)
        .create()
        .expect("create Kafka admin client")
}

struct TestAcls<'a> {
    bootstrap: &'a str,
    principal: String,
    rules: Vec<(String, &'static str)>,
}

impl TestAcls<'_> {
    fn command(&self, resource: &str, pattern: &str, action: &str) -> Result<(), String> {
        let output = Command::new(env::var("KAFKA_ACLS").unwrap_or_else(|_| "kafka-acls".into()))
            .args([
                "--bootstrap-server",
                self.bootstrap,
                action,
                "--topic",
                resource,
                "--resource-pattern-type",
                pattern,
                "--allow-principal",
                &self.principal,
                "--operation",
                "Describe",
            ])
            .args(if action == "--remove" {
                &["--force"][..]
            } else {
                &[]
            })
            .output()
            .map_err(|err| format!("could not run kafka-acls: {err}"))?;
        if !output.status.success() {
            return Err(format!(
                "{}: {}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            ));
        }
        Ok(())
    }

    fn add(&mut self, resource: &str, pattern: &'static str) {
        self.command(resource, pattern, "--add")
            .expect("add test ACL");
        self.rules.push((resource.into(), pattern));
    }
}

impl Drop for TestAcls<'_> {
    fn drop(&mut self) {
        let mut failed = false;
        for (resource, pattern) in &self.rules {
            if let Err(err) = self.command(resource, pattern, "--remove") {
                failed = true;
                eprintln!(
                    "could not remove {pattern} ACL on {resource} for {}: {err}",
                    self.principal
                );
            }
        }
        // Try every rule and preserve any original test panic.
        if failed && !std::thread::panicking() {
            panic!("failed to remove test ACLs for {}", self.principal);
        }
    }
}

#[tokio::test]
#[ignore = "requires KAFKA_ACL_HOST for an isolated Kafka broker with an authorizer, and kafka-acls"]
async fn describe_acls_matches_literal_wildcard_and_prefix() {
    let bootstrap = env::var("KAFKA_ACL_HOST").expect("set the isolated Kafka broker address");
    let suffix = rand::random::<u32>();
    let prefix = format!("rdkafka-acl-{suffix}-");
    let topic = format!("{prefix}topic");
    let principal = format!("User:rdkafka-acl-{suffix}");
    let mut fixture = TestAcls {
        bootstrap: &bootstrap,
        principal,
        rules: Vec::new(),
    };
    let client = admin(&bootstrap);
    let opts = AdminOptions::new().request_timeout(Some(Duration::from_secs(5)));
    let filter =
        AclBindingFilter::matching_resource(AclResourceType::RD_KAFKA_RESOURCE_TOPIC, &topic);
    fixture.add(&format!("unrelated-{suffix}"), "literal");
    assert!(client
        .describe_acls(&filter, &opts)
        .await
        .unwrap()
        .is_empty());

    fixture.add(&topic, "literal");
    fixture.add("*", "literal");
    fixture.add(&prefix, "prefixed");
    let matches = client.describe_acls(&filter, &opts).await.unwrap();
    drop(client);
    assert_eq!(matches.len(), 3);
}

#[tokio::test]
async fn rejects_omitted_requested_permissions() {
    use rdkafka::error::KafkaError;

    // MockCluster omits authorized operations even when requested.
    let cluster = rdkafka::mocking::MockCluster::new(1).unwrap();
    cluster.create_topic("orders", 1, 1).unwrap();
    let client = admin(&cluster.bootstrap_servers());
    let opts = AdminOptions::new()
        .broker_id(1)
        .request_timeout(Some(Duration::from_secs(5)))
        .include_authorized_operations(true);
    let cluster = client.describe_cluster(&opts).await;
    let topics = client.describe_topics(["orders"], &opts).await;
    for error in [cluster.unwrap_err(), topics.unwrap_err()] {
        assert!(matches!(
            error,
            KafkaError::AdminOpCreation(message) if message.contains("omitted requested authorized operations")
        ));
    }
}

#[tokio::test]
async fn describe_cluster_omits_unrequested_permissions() {
    let cluster = rdkafka::mocking::MockCluster::new(1).unwrap();
    let client = admin(&cluster.bootstrap_servers());
    let timeout = Duration::from_secs(5);
    let opts = AdminOptions::new()
        .broker_id(1)
        .request_timeout(Some(timeout));
    let description = client.describe_cluster(&opts).await.unwrap();
    drop(client);

    assert!(description.authorized_operations.is_empty());
}

#[tokio::test]
#[ignore = "requires KAFKA_ACL_HOST for a dedicated broker supporting Metadata v8 and admin permissions"]
async fn describes_cluster_and_topics_with_owned_permissions() {
    use rdkafka::admin::{NewTopic, TopicReplication};
    use rdkafka::error::RDKafkaErrorCode;

    let client = admin(&env::var("KAFKA_ACL_HOST").unwrap());
    let name = format!("rdkafka-describe-{}", rand::random::<u32>());
    let missing = format!("{name}-missing");
    let timeout = Duration::from_secs(10);
    let opts = AdminOptions::new().request_timeout(Some(timeout));
    let basic = client.describe_cluster(&opts).await.unwrap();
    assert!(basic.authorized_operations.is_empty());
    let permissions = AdminOptions::new()
        .request_timeout(Some(timeout))
        .include_authorized_operations(true);
    let cluster = client.describe_cluster(&permissions).await.unwrap();

    // Check permissions before looking up a missing topic. Older brokers
    // can auto-create it and cannot report authorized operations.
    assert!(cluster
        .authorized_operations
        .contains(&AclOperation::RD_KAFKA_ACL_OPERATION_ALTER));

    let topic = NewTopic::new(&name, 1, TopicReplication::Fixed(1));
    client
        .create_topics([&topic], &opts)
        .await
        .unwrap()
        .pop()
        .unwrap()
        .unwrap();
    let results = client
        .describe_topics([missing.as_str(), name.as_str()], &permissions)
        .await;
    // Attempt cleanup even when describing the topics failed.
    let cleanup = client.delete_topics(&[&name], &opts).await;
    let results = results.unwrap();
    cleanup.unwrap().pop().unwrap().unwrap();
    drop(client);

    assert_eq!(results.len(), 2);
    assert_eq!(
        results[0],
        Err((missing, RDKafkaErrorCode::UnknownTopicOrPartition))
    );
    let topic = results[1].as_ref().unwrap();
    assert_eq!(topic.name, name);
    assert!(topic
        .authorized_operations
        .contains(&AclOperation::RD_KAFKA_ACL_OPERATION_READ));
}
