//! The limits table (`obs-tenants`) in `DynamoDB`, with the current query service's keys and
//! expressions (`leasyd_service::limits::Table`).

use std::collections::HashMap;

use aws_sdk_dynamodb::Client;
use aws_sdk_dynamodb::types::{AttributeValue, ReturnValue};
use leasyd_service::limits::{Counted, Table, TenantRow};

/// `obs-tenants` (or `TENANTS_TABLE`).
pub struct DynamoTenants {
    /// The client.
    pub client: Client,
    /// The table name.
    pub table: String,
}

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_owned())
}

fn n(v: i64) -> AttributeValue {
    AttributeValue::N(v.to_string())
}

fn num(v: Option<&AttributeValue>) -> Option<i64> {
    v.and_then(|a| a.as_n().ok())
        .and_then(|x| x.parse::<f64>().ok())
        .map(|x| {
            #[allow(clippy::cast_possible_truncation, reason = "whole numbers stored as N")]
            let i = x as i64;
            i
        })
}

fn failed_condition<E: std::fmt::Debug>(e: &aws_sdk_dynamodb::error::SdkError<E>) -> bool {
    format!("{e:?}").contains("ConditionalCheckFailed")
}

fn text<E: std::fmt::Display>(e: E) -> String {
    e.to_string()
}

impl DynamoTenants {
    async fn get(
        &self,
        pk: &str,
        consistent: bool,
    ) -> Result<Option<HashMap<String, AttributeValue>>, String> {
        let out = self
            .client
            .get_item()
            .table_name(&self.table)
            .key("pk", s(pk))
            .consistent_read(consistent)
            .send()
            .await
            .map_err(|e| format!("{e:?}"))?;
        Ok(out.item)
    }
}

impl Table for DynamoTenants {
    async fn tenant(&self, tenant: &str) -> Result<Option<TenantRow>, String> {
        Ok(self
            .get(&format!("tenant#{tenant}"), false)
            .await?
            .map(|item| TenantRow {
                plan: item.get("plan").and_then(|a| a.as_s().ok()).cloned(),
                search_units_per_day: num(item.get("search_units_per_day")),
            }))
    }

    async fn usage(&self, tenant: &str, day: &str) -> Result<i64, String> {
        let item = self.get(&format!("usage#search#{tenant}#{day}"), false).await?;
        Ok(item.and_then(|i| num(i.get("n"))).unwrap_or(0))
    }

    async fn count_rate(
        &self,
        kind: &str,
        tenant: &str,
        minute: i64,
        limit: i64,
        expires: i64,
    ) -> Result<Counted, String> {
        let out = self
            .client
            .update_item()
            .table_name(&self.table)
            .key("pk", s(&format!("rate#{kind}#{tenant}#{minute}")))
            .update_expression("ADD n :one SET expires = :exp")
            .condition_expression("attribute_not_exists(n) OR n < :max")
            .expression_attribute_values(":one", n(1))
            .expression_attribute_values(":max", n(limit))
            .expression_attribute_values(":exp", n(expires))
            .return_values(ReturnValue::UpdatedNew)
            .send()
            .await;
        match out {
            Ok(o) => Ok(Counted::Ok(
                num(o.attributes.as_ref().and_then(|a| a.get("n"))).unwrap_or(1),
            )),
            Err(e) if failed_condition(&e) => Ok(Counted::Over),
            Err(e) => Err(format!("{e:?}")),
        }
    }

    async fn add_usage(&self, tenant: &str, day: &str, count: i64, expires: i64) -> Result<(), String> {
        self.client
            .update_item()
            .table_name(&self.table)
            .key("pk", s(&format!("usage#search#{tenant}#{day}")))
            .update_expression("ADD n :n SET expires = :exp")
            .expression_attribute_values(":n", n(count))
            .expression_attribute_values(":exp", n(expires))
            .send()
            .await
            .map(|_| ())
            .map_err(|e| format!("{e:?}"))
    }

    async fn take_lease(
        &self,
        tenant: &str,
        job: &str,
        now: i64,
        lease_s: i64,
        limit: usize,
    ) -> Result<Counted, String> {
        let pk = format!("inflight#{tenant}");
        let read = |item: Option<HashMap<String, AttributeValue>>| {
            item.and_then(|i| i.get("leases").and_then(|l| l.as_m().ok()).cloned())
        };
        let mut held = read(self.get(&pk, true).await?);
        if held.is_none() {
            let made = self
                .client
                .update_item()
                .table_name(&self.table)
                .key("pk", s(&pk))
                .update_expression("SET leases = :m, expires = :exp")
                .condition_expression("attribute_not_exists(leases)")
                .expression_attribute_values(
                    ":m",
                    AttributeValue::M(HashMap::from([(job.to_owned(), n(now + lease_s))])),
                )
                .expression_attribute_values(":exp", n(now + 86_400))
                .send()
                .await;
            match made {
                Ok(_) => return Ok(Counted::Ok(1)),
                // Someone else made it first: take a slot as below.
                Err(e) if failed_condition(&e) => held = read(self.get(&pk, true).await?),
                Err(e) => return Err(format!("{e:?}")),
            }
        }
        let current = held.unwrap_or_default();
        let expired: Vec<&String> = current
            .iter()
            .filter(|(_, v)| num(Some(v)).unwrap_or(0) <= now)
            .map(|(k, _)| k)
            .take(50)
            .collect();
        if !expired.is_empty() {
            let mut req = self
                .client
                .update_item()
                .table_name(&self.table)
                .key("pk", s(&pk))
                .update_expression(format!(
                    "REMOVE {}",
                    (0..expired.len())
                        .map(|i| format!("leases.#e{i}"))
                        .collect::<Vec<_>>()
                        .join(", ")
                ));
            for (i, k) in expired.iter().enumerate() {
                req = req.expression_attribute_names(format!("#e{i}"), (*k).clone());
            }
            req.send().await.map_err(|e| format!("{e:?}"))?;
        }
        let out = self
            .client
            .update_item()
            .table_name(&self.table)
            .key("pk", s(&pk))
            .update_expression("SET leases.#j = :exp, expires = :ttl")
            .condition_expression("size(leases) < :max")
            .expression_attribute_names("#j", job)
            .expression_attribute_values(":exp", n(now + lease_s))
            .expression_attribute_values(":max", n(i64::try_from(limit).unwrap_or(i64::MAX)))
            .expression_attribute_values(":ttl", n(now + 86_400))
            .return_values(ReturnValue::AllNew)
            .send()
            .await;
        match out {
            Ok(o) => {
                let held = o
                    .attributes
                    .as_ref()
                    .and_then(|a| a.get("leases"))
                    .and_then(|l| l.as_m().ok())
                    .map_or(1, HashMap::len);
                Ok(Counted::Ok(i64::try_from(held).unwrap_or(i64::MAX)))
            }
            Err(e) if failed_condition(&e) => Ok(Counted::Over),
            Err(e) => Err(format!("{e:?}")),
        }
    }

    async fn give_back(&self, tenant: &str, job: &str) -> Result<(), String> {
        self.client
            .update_item()
            .table_name(&self.table)
            .key("pk", s(&format!("inflight#{tenant}")))
            .update_expression("REMOVE leases.#j")
            .expression_attribute_names("#j", job)
            .send()
            .await
            .map(|_| ())
            .map_err(text)
    }
}
