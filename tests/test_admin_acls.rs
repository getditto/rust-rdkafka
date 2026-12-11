//! This test adds a wildcard ACL. Use a Kafka broker isolated from other workloads.

use std::collections::HashSet;
use std::env;
use std::process::{Command, Output};
use std::time::Duration;

use rdkafka::admin::{
    AclBinding, AclBindingFilter, AclOperation, AclPermissionType, AclResourcePatternType,
    AclResourceType, AdminClient, AdminOptions,
};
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
    fn command(&self, resource: &str, pattern: &str, action: &str) -> Output {
        Command::new(env::var("KAFKA_ACLS").unwrap_or_else(|_| "kafka-acls".into()))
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
            .expect("run kafka-acls")
    }

    fn add(&mut self, resource: &str, pattern: &'static str) {
        let output = self.command(resource, pattern, "--add");
        assert!(
            output.status.success(),
            "kafka-acls failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        self.rules.push((resource.into(), pattern));
    }
}

impl Drop for TestAcls<'_> {
    fn drop(&mut self) {
        for (resource, pattern) in &self.rules {
            let output = self.command(resource, pattern, "--remove");
            if !output.status.success() {
                eprintln!(
                    "could not remove test ACL: {}",
                    String::from_utf8_lossy(&output.stderr)
                );
            }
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
        principal: principal.clone(),
        rules: Vec::new(),
    };
    fixture.add(&topic, "literal");
    fixture.add("*", "literal");
    fixture.add(&prefix, "prefixed");
    fixture.add(&format!("unrelated-{suffix}"), "literal");

    let client = admin(&bootstrap);
    let opts = AdminOptions::new().request_timeout(Some(Duration::from_secs(5)));
    let filter = AclBindingFilter {
        principal: Some(&principal),
        ..AclBindingFilter::matching_resource(AclResourceType::RD_KAFKA_RESOURCE_TOPIC, &topic)
    };
    let bindings = client
        .describe_acls(&filter, &opts)
        .await
        .expect("describe topic ACLs");

    let unrelated_principal = format!("{principal}-unrelated");
    let empty = client
        .describe_acls(
            &AclBindingFilter {
                principal: Some(&unrelated_principal),
                ..filter
            },
            &opts,
        )
        .await
        .expect("describe topic ACLs for an unrelated principal");
    assert!(empty.is_empty());
    drop(client);

    let expected = [
        (
            topic.as_str(),
            AclResourcePatternType::RD_KAFKA_RESOURCE_PATTERN_LITERAL,
        ),
        (
            "*",
            AclResourcePatternType::RD_KAFKA_RESOURCE_PATTERN_LITERAL,
        ),
        (
            prefix.as_str(),
            AclResourcePatternType::RD_KAFKA_RESOURCE_PATTERN_PREFIXED,
        ),
    ]
    .into_iter()
    .map(|(name, pattern_type)| AclBinding {
        resource_type: AclResourceType::RD_KAFKA_RESOURCE_TOPIC,
        resource_name: name.into(),
        pattern_type,
        principal: principal.clone(),
        host: "*".into(),
        operation: AclOperation::RD_KAFKA_ACL_OPERATION_DESCRIBE,
        permission_type: AclPermissionType::RD_KAFKA_ACL_PERMISSION_TYPE_ALLOW,
    })
    .collect::<HashSet<_>>();
    assert_eq!(bindings.len(), expected.len());
    assert_eq!(bindings.into_iter().collect::<HashSet<_>>(), expected);
}
