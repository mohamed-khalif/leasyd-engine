//! `obs-index` and `obs-usage` in `DynamoDB` (`leasyd_compact::catalog::Catalog`), with the current
//! compaction's keys, conditions and expressions.

use std::collections::HashMap;
use std::time::Duration;

use async_trait::async_trait;
use aws_sdk_dynamodb::Client;
use aws_sdk_dynamodb::primitives::Blob;
use aws_sdk_dynamodb::types::{AttributeValue, DeleteRequest, KeysAndAttributes, PutRequest, WriteRequest};
use leasyd_compact::catalog::{Attr, Catalog, Item, PutIf, key_of};

/// The two tables.
pub struct DynamoCatalog {
    /// The client.
    pub client: Client,
    /// `INDEX_TABLE`.
    pub index: String,
    /// `USAGE_TABLE` (empty: none).
    pub usage: String,
}

fn to_av(a: &Attr) -> AttributeValue {
    match a {
        Attr::S(s) => AttributeValue::S(s.clone()),
        Attr::N(n) => AttributeValue::N(n.clone()),
        Attr::B(b) => AttributeValue::B(Blob::new(b.clone())),
        Attr::L(l) => AttributeValue::L(l.iter().map(to_av).collect()),
        Attr::M(m) => AttributeValue::M(m.iter().map(|(k, v)| (k.clone(), to_av(v))).collect()),
        Attr::SS(s) => AttributeValue::Ss(s.iter().cloned().collect()),
        Attr::Bool(b) => AttributeValue::Bool(*b),
    }
}

fn from_av(a: &AttributeValue) -> Option<Attr> {
    Some(match a {
        AttributeValue::S(s) => Attr::S(s.clone()),
        AttributeValue::N(n) => Attr::N(n.clone()),
        AttributeValue::B(b) => Attr::B(b.as_ref().to_vec()),
        AttributeValue::L(l) => Attr::L(l.iter().filter_map(from_av).collect()),
        AttributeValue::M(m) => Attr::M(
            m.iter()
                .filter_map(|(k, v)| Some((k.clone(), from_av(v)?)))
                .collect(),
        ),
        AttributeValue::Ss(s) => Attr::SS(s.iter().cloned().collect()),
        AttributeValue::Bool(b) => Attr::Bool(*b),
        _ => return None,
    })
}

fn to_item(i: &Item) -> HashMap<String, AttributeValue> {
    i.iter().map(|(k, v)| (k.clone(), to_av(v))).collect()
}

fn from_item(i: &HashMap<String, AttributeValue>) -> Item {
    i.iter()
        .filter_map(|(k, v)| Some((k.clone(), from_av(v)?)))
        .collect()
}

fn key(pk: &str, sk: &str) -> HashMap<String, AttributeValue> {
    HashMap::from([
        ("pk".to_owned(), AttributeValue::S(pk.to_owned())),
        ("sk".to_owned(), AttributeValue::S(sk.to_owned())),
    ])
}

fn text<E: std::fmt::Debug>(e: E) -> String {
    let s = format!("{e:?}");
    s.chars().take(500).collect()
}

fn failed_condition<E: std::fmt::Debug>(e: &E) -> bool {
    format!("{e:?}").contains("ConditionalCheckFailed")
}

impl DynamoCatalog {
    /// Batch writes with retries of unprocessed items (as `_batch_write`).
    async fn batch(&self, requests: Vec<WriteRequest>) -> Result<(), String> {
        for chunk in requests.chunks(25) {
            let mut pending = chunk.to_vec();
            for attempt in 0..8u32 {
                let out = self
                    .client
                    .batch_write_item()
                    .request_items(&self.index, pending.clone())
                    .send()
                    .await
                    .map_err(text)?;
                pending = out
                    .unprocessed_items
                    .and_then(|mut u| u.remove(&self.index))
                    .unwrap_or_default();
                if pending.is_empty() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis((100u64 << attempt).min(5000))).await;
            }
            if !pending.is_empty() {
                return Err(format!("{} catalog writes left unprocessed", pending.len()));
            }
        }
        Ok(())
    }
}

#[async_trait]
impl Catalog for DynamoCatalog {
    async fn query_range(
        &self,
        pk: &str,
        between: Option<(&str, &str)>,
        at_least: Option<(&str, &str)>,
        consistent: bool,
    ) -> Result<(Vec<Item>, f64), String> {
        let mut out = Vec::new();
        let mut units = 0.0;
        let mut start = None;
        loop {
            let mut req = self
                .client
                .query()
                .table_name(&self.index)
                .expression_attribute_values(":pk", AttributeValue::S(pk.to_owned()))
                .consistent_read(consistent)
                .return_consumed_capacity(aws_sdk_dynamodb::types::ReturnConsumedCapacity::Total)
                .set_exclusive_start_key(start);
            req = match between {
                Some((lo, hi)) => req
                    .key_condition_expression("pk = :pk AND sk BETWEEN :lo AND :hi")
                    .expression_attribute_values(":lo", AttributeValue::S(lo.to_owned()))
                    .expression_attribute_values(":hi", AttributeValue::S(hi.to_owned())),
                None => req.key_condition_expression("pk = :pk"),
            };
            if let Some((name, v)) = at_least {
                req = req
                    .filter_expression("#f >= :least")
                    .expression_attribute_names("#f", name)
                    .expression_attribute_values(":least", AttributeValue::S(v.to_owned()));
            }
            let r = req.send().await.map_err(text)?;
            units += r
                .consumed_capacity()
                .and_then(aws_sdk_dynamodb::types::ConsumedCapacity::capacity_units)
                .unwrap_or(0.0);
            out.extend(r.items().iter().map(from_item));
            start = r.last_evaluated_key;
            if start.is_none() {
                return Ok((out, units));
            }
        }
    }

    async fn get(&self, pk: &str, sk: &str) -> Result<Option<Item>, String> {
        let out = self
            .client
            .get_item()
            .table_name(&self.index)
            .set_key(Some(key(pk, sk)))
            .consistent_read(true)
            .send()
            .await
            .map_err(text)?;
        Ok(out.item.as_ref().map(from_item))
    }

    async fn query(&self, pk: &str) -> Result<Vec<Item>, String> {
        let mut out = Vec::new();
        let mut start = None;
        loop {
            let r = self
                .client
                .query()
                .table_name(&self.index)
                .key_condition_expression("pk = :pk")
                .expression_attribute_values(":pk", AttributeValue::S(pk.to_owned()))
                .consistent_read(true)
                .set_exclusive_start_key(start)
                .send()
                .await
                .map_err(text)?;
            out.extend(r.items().iter().map(from_item));
            start = r.last_evaluated_key;
            if start.is_none() {
                return Ok(out);
            }
        }
    }

    async fn put(&self, item: Item, cond: PutIf) -> Result<bool, String> {
        let mut req = self
            .client
            .put_item()
            .table_name(&self.index)
            .set_item(Some(to_item(&item)));
        match cond {
            PutIf::Always => {}
            PutIf::Absent => req = req.condition_expression("attribute_not_exists(pk)"),
            PutIf::AbsentOrExpired(now) => {
                req = req
                    .condition_expression("attribute_not_exists(pk) OR expires_at < :now")
                    .expression_attribute_values(":now", AttributeValue::N(now.to_string()));
            }
        }
        match req.send().await {
            Ok(_) => Ok(true),
            Err(e) if failed_condition(&e) => Ok(false),
            Err(e) => Err(text(e)),
        }
    }

    async fn add(&self, pk: &str, sk: &str, adds: Vec<(String, Attr)>) -> Result<(), String> {
        let mut req = self
            .client
            .update_item()
            .table_name(&self.index)
            .set_key(Some(key(pk, sk)));
        let mut parts = Vec::new();
        for (i, (name, v)) in adds.iter().enumerate() {
            parts.push(format!("#a{i} :a{i}"));
            req = req
                .expression_attribute_names(format!("#a{i}"), name)
                .expression_attribute_values(format!(":a{i}"), to_av(v));
        }
        req.update_expression(format!("ADD {}", parts.join(", ")))
            .send()
            .await
            .map(|_| ())
            .map_err(text)
    }

    async fn set(&self, pk: &str, sk: &str, name: &str, value: Attr) -> Result<(), String> {
        self.client
            .update_item()
            .table_name(&self.index)
            .set_key(Some(key(pk, sk)))
            .update_expression("SET #s = :v")
            .expression_attribute_names("#s", name)
            .expression_attribute_values(":v", to_av(&value))
            .send()
            .await
            .map(|_| ())
            .map_err(text)
    }

    async fn set_if(
        &self,
        pk: &str,
        sk: &str,
        sets: Vec<(String, Attr)>,
        when: (String, Attr),
    ) -> Result<bool, String> {
        let mut req = self
            .client
            .update_item()
            .table_name(&self.index)
            .set_key(Some(key(pk, sk)))
            .condition_expression("#w = :w")
            .expression_attribute_names("#w", &when.0)
            .expression_attribute_values(":w", to_av(&when.1));
        let mut parts = Vec::new();
        for (i, (name, v)) in sets.iter().enumerate() {
            parts.push(format!("#s{i} = :s{i}"));
            req = req
                .expression_attribute_names(format!("#s{i}"), name)
                .expression_attribute_values(format!(":s{i}"), to_av(v));
        }
        match req
            .update_expression(format!("SET {}", parts.join(", ")))
            .send()
            .await
        {
            Ok(_) => Ok(true),
            Err(e) if failed_condition(&e) => Ok(false),
            Err(e) => Err(text(e)),
        }
    }

    async fn delete(&self, pk: &str, sk: &str, owner: Option<&str>) -> Result<(), String> {
        let mut req = self
            .client
            .delete_item()
            .table_name(&self.index)
            .set_key(Some(key(pk, sk)));
        if let Some(o) = owner {
            req = req
                .condition_expression("#o = :o")
                .expression_attribute_names("#o", "owner")
                .expression_attribute_values(":o", AttributeValue::S(o.to_owned()));
        }
        match req.send().await {
            Ok(_) => Ok(()),
            Err(e) if failed_condition(&e) => Ok(()),
            Err(e) => Err(text(e)),
        }
    }

    async fn batch_put(&self, items: Vec<Item>) -> Result<(), String> {
        let reqs = items
            .iter()
            .map(|i| {
                PutRequest::builder()
                    .set_item(Some(to_item(i)))
                    .build()
                    .map(|p| WriteRequest::builder().put_request(p).build())
            })
            .collect::<Result<Vec<_>, _>>()
            .map_err(text)?;
        self.batch(reqs).await
    }

    async fn batch_delete(&self, keys: Vec<(String, String)>) -> Result<(), String> {
        let reqs = keys
            .iter()
            .map(|(p, s)| {
                DeleteRequest::builder()
                    .set_key(Some(key(p, s)))
                    .build()
                    .map(|d| WriteRequest::builder().delete_request(d).build())
            })
            .collect::<Result<Vec<_>, _>>()
            .map_err(text)?;
        self.batch(reqs).await
    }

    async fn batch_get(&self, keys: Vec<(String, String)>) -> Result<Vec<Item>, String> {
        let mut out = Vec::new();
        for chunk in keys.chunks(100) {
            let mut pending = Some(
                KeysAndAttributes::builder()
                    .set_keys(Some(chunk.iter().map(|(p, s)| key(p, s)).collect()))
                    .consistent_read(true)
                    .build()
                    .map_err(text)?,
            );
            while let Some(req) = pending.take() {
                let r = self
                    .client
                    .batch_get_item()
                    .request_items(&self.index, req)
                    .send()
                    .await
                    .map_err(text)?;
                if let Some(items) = r.responses.as_ref().and_then(|m| m.get(&self.index)) {
                    out.extend(items.iter().map(from_item));
                }
                pending = r
                    .unprocessed_keys
                    .and_then(|mut u| u.remove(&self.index))
                    .filter(|k| !k.keys().is_empty());
            }
        }
        Ok(out)
    }

    async fn put_usage(&self, item: Item) -> Result<(), String> {
        if self.usage.is_empty() {
            return Ok(());
        }
        let _ = key_of;
        self.client
            .put_item()
            .table_name(&self.usage)
            .set_item(Some(to_item(&item)))
            .send()
            .await
            .map(|_| ())
            .map_err(text)
    }
}
