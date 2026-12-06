//! `obs-tenants` as the ingest uses it (`leasyd_ingest::meter::Tenants`), with the current ingest's
//! keys and expressions: `tenant#<t>`, `meter#<t>#<day>`, `drop#<t>`, `key#<sha256>`.

use async_trait::async_trait;
use aws_sdk_dynamodb::types::AttributeValue;
use leasyd_ingest::meter::{BrowserKey, TenantLimits, Tenants};

use crate::tenants::DynamoTenants;

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_owned())
}

fn text(item: &std::collections::HashMap<String, AttributeValue>, k: &str) -> Option<String> {
    item.get(k).and_then(|a| a.as_s().ok()).cloned()
}

fn int(item: &std::collections::HashMap<String, AttributeValue>, k: &str) -> Option<i64> {
    item.get(k)
        .and_then(|a| a.as_n().ok())
        .and_then(|n| n.parse::<i64>().ok())
}

impl DynamoTenants {
    async fn item(
        &self,
        pk: &str,
        projection: Option<&str>,
    ) -> Result<Option<std::collections::HashMap<String, AttributeValue>>, String> {
        let mut req = self.client.get_item().table_name(&self.table).key("pk", s(pk));
        if let Some(p) = projection {
            req = req.projection_expression(p);
            if p.contains("#b") {
                req = req.expression_attribute_names("#b", "bytes");
            }
        }
        req.send().await.map(|o| o.item).map_err(|e| format!("{e:?}"))
    }
}

#[async_trait]
impl Tenants for DynamoTenants {
    async fn limits(&self, tenant: &str) -> Result<TenantLimits, String> {
        let item = self
            .item(
                &format!("tenant#{tenant}"),
                Some("daily_cap_bytes, trial_ends_at, billing_status"),
            )
            .await?
            .unwrap_or_default();
        Ok(TenantLimits {
            cap: int(&item, "daily_cap_bytes"),
            trial_end: text(&item, "trial_ends_at"),
            billing: text(&item, "billing_status"),
        })
    }

    async fn meter_bytes(&self, tenant: &str, day: &str) -> Result<i64, String> {
        let item = self
            .item(&format!("meter#{tenant}#{day}"), Some("#b"))
            .await?
            .unwrap_or_default();
        Ok(int(&item, "bytes").unwrap_or(0))
    }

    async fn drop_rules(&self, tenant: &str) -> Result<Option<String>, String> {
        let item = self
            .item(&format!("drop#{tenant}"), Some("rules_json"))
            .await?
            .unwrap_or_default();
        Ok(text(&item, "rules_json"))
    }

    async fn add_meter(&self, tenant: &str, day: &str, counts: &[(String, i64)]) -> Result<(), String> {
        let adds: Vec<String> = (0..counts.len()).map(|i| format!("#c{i} :c{i}")).collect();
        let mut req = self
            .client
            .update_item()
            .table_name(&self.table)
            .key("pk", s(&format!("meter#{tenant}#{day}")))
            .update_expression(format!("ADD {} SET tenant = :t, #d = :d", adds.join(", ")))
            .expression_attribute_names("#d", "day")
            .expression_attribute_values(":t", s(tenant))
            .expression_attribute_values(":d", s(day));
        for (i, (name, v)) in counts.iter().enumerate() {
            req = req
                .expression_attribute_names(format!("#c{i}"), name)
                .expression_attribute_values(format!(":c{i}"), AttributeValue::N(v.to_string()));
        }
        req.send().await.map(|_| ()).map_err(|e| format!("{e:?}"))
    }

    async fn browser_key(&self, sha256: &str) -> Result<Option<BrowserKey>, String> {
        Ok(self
            .item(&format!("key#{sha256}"), None)
            .await?
            .map(|item| BrowserKey {
                tenant: text(&item, "tenant").unwrap_or_default(),
                scope: text(&item, "scope").unwrap_or_default(),
                status: text(&item, "status").unwrap_or_default(),
                origins: item
                    .get("origins")
                    .and_then(|a| a.as_l().ok())
                    .map(|l| l.iter().map(|o| o.as_s().cloned().unwrap_or_default()).collect())
                    .unwrap_or_default(),
            }))
    }
}

impl DynamoTenants {
    /// A tenant's Firehose buffer (`buffer_seconds`), which the merger keeps.
    pub async fn buffer_seconds(&self, tenant: &str) -> Result<Option<f64>, String> {
        let item = self
            .item(&format!("tenant#{tenant}"), Some("buffer_seconds"))
            .await?
            .unwrap_or_default();
        Ok(item
            .get("buffer_seconds")
            .and_then(|a| a.as_n().ok())
            .and_then(|n| n.parse().ok()))
    }
}
