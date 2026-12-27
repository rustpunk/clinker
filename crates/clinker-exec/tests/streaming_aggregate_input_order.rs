//! A streaming Aggregate accepts every order the planner accepts for it.
//!
//! The planner streams an Aggregate when its input is sorted by exactly the
//! `group_by` fields, in any order of the fields, in either direction and
//! with nulls at either end. Input sorted that way must run, and must give
//! the groups that `strategy: hash` gives.

#![cfg(feature = "test-utils")]

#[path = "common/spilling_runs.rs"]
mod spilling_runs;

use std::cmp::Ordering;

/// `d` and `k` of one input row; `None` is null. An empty text field of a CSV
/// file is an empty string, so `k` is never null.
type Key = (Option<i64>, &'static str);

#[derive(Clone, Copy)]
struct Order {
    /// `d` before `k`.
    day_first: bool,
    day: (&'static str, &'static str),
    kind: (&'static str, &'static str),
}

fn directed<T: Ord>(a: Option<T>, b: Option<T>, (order, nulls): (&str, &str)) -> Ordering {
    let null_side = if nulls == "first" {
        Ordering::Less
    } else {
        Ordering::Greater
    };
    match (a, b) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => null_side,
        (Some(_), None) => null_side.reverse(),
        (Some(a), Some(b)) if order == "desc" => b.cmp(&a),
        (Some(a), Some(b)) => a.cmp(&b),
    }
}

impl Order {
    fn compare(&self, a: &Key, b: &Key) -> Ordering {
        let day = directed(a.0, b.0, self.day);
        let kind = directed(Some(a.1), Some(b.1), self.kind);
        if self.day_first {
            day.then(kind)
        } else {
            kind.then(day)
        }
    }

    fn declared(&self) -> String {
        let field = |name: &str, (order, nulls): (&str, &str)| {
            format!("{{ field: {name}, order: {order}, null_order: {nulls} }}")
        };
        let (day, kind) = (field("d", self.day), field("k", self.kind));
        if self.day_first {
            format!("[{day}, {kind}]")
        } else {
            format!("[{kind}, {day}]")
        }
    }

    fn every() -> Vec<Order> {
        let directions = [
            ("asc", "first"),
            ("asc", "last"),
            ("desc", "first"),
            ("desc", "last"),
        ];
        let mut orders = Vec::new();
        for day_first in [true, false] {
            for day in directions {
                for kind in directions {
                    orders.push(Order {
                        day_first,
                        day,
                        kind,
                    });
                }
            }
        }
        orders
    }
}

fn pipeline(declared: &str, group_by: &str, strategy: &str, sinks: &str) -> String {
    format!(
        r#"
pipeline:
  name: input_order
  memory: {{ limit: "512M", backpressure: spill }}
nodes:
  - type: source
    name: rows
    config:
      name: rows
      type: csv
      path: rows.csv
      sort_order: {declared}
      schema:
        - {{ name: d, type: {{ nullable: int }} }}
        - {{ name: k, type: {{ nullable: string }} }}
        - {{ name: v, type: int }}
  - type: aggregate
    name: grouped
    input: rows
    config:
      group_by: {group_by}
      strategy: {strategy}
      cxl: |
        emit n = count(*)
        emit total = sum(v)
  - {{ type: sink, name: groups, input: grouped, config: {{ name: groups, type: csv, path: groups.csv }} }}
{sinks}"#
    )
}

/// `per_group` rows of each of the 25 keys, sorted by `order`.
fn sorted_rows(order: &Order, per_group: usize) -> String {
    let days = [None, Some(-1), Some(2), Some(9), Some(10)];
    let kinds = ["", "a", "B", "b", "ba"];
    let mut keys: Vec<Key> = days
        .into_iter()
        .flat_map(|day| kinds.into_iter().map(move |kind| (day, kind)))
        .collect();
    keys.sort_by(|a, b| order.compare(a, b));
    let mut csv = String::from("d,k,v\n");
    for (at, (day, kind)) in keys.into_iter().enumerate() {
        let day = day.map(|day| day.to_string()).unwrap_or_default();
        for row in 0..per_group {
            csv.push_str(&format!("{day},{kind},{}\n", at + row));
        }
    }
    csv
}

/// The key columns of a groups file, in the order the groups were written.
fn keys_in_order(csv: &str, group_by: &str) -> Vec<(String, String)> {
    csv.lines()
        .skip(1)
        .map(|line| {
            let fields: Vec<&str> = line.split(',').collect();
            if group_by == "[d, k]" {
                (fields[0].to_string(), fields[1].to_string())
            } else {
                (fields[1].to_string(), fields[0].to_string())
            }
        })
        .collect()
}

#[test]
fn every_accepted_order_gives_the_groups_hash_gives() {
    let root = tempfile::tempdir().expect("workspace");
    for order in Order::every() {
        let csv = sorted_rows(&order, 3);
        for group_by in ["[d, k]", "[k, d]"] {
            let run = |strategy: &str| {
                let yaml = pipeline(&order.declared(), group_by, strategy, "");
                spilling_runs::run(root.path(), &yaml, &[("rows", &csv)], &["groups"], None)
                    .outputs
                    .remove("groups")
                    .expect("groups")
            };
            let sorted = |groups: &str| {
                let mut lines: Vec<String> = groups.lines().map(String::from).collect();
                lines.sort();
                lines
            };
            // `streaming` is refused at compile time when the planner would
            // not stream, so this run also proves the plan streams.
            let streamed = run("streaming");
            assert_eq!(
                sorted(&streamed),
                sorted(&run("hash")),
                "{} grouped by {group_by}",
                order.declared()
            );
            assert_eq!(streamed, run("streaming"), "a repeated run");

            // Groups leave in the order of the input.
            let mut input: Vec<(String, String)> = csv
                .lines()
                .skip(1)
                .map(|line| {
                    let mut fields = line.split(',').map(String::from);
                    (fields.next().unwrap(), fields.next().unwrap())
                })
                .collect();
            input.dedup();
            assert_eq!(keys_in_order(&streamed, group_by), input);
        }
    }
}

/// The Sink `copy` reads the Source too, so the Source holds its rows for the
/// Aggregate and spills them when memory is short.
#[test]
fn a_reordered_descending_input_that_spills_gives_the_same_groups() {
    let root = tempfile::tempdir().expect("workspace");
    let order = Order {
        day_first: true,
        day: ("desc", "last"),
        kind: ("asc", "first"),
    };
    let csv = sorted_rows(&order, 200);
    let copy = "  - { type: sink, name: copy, input: rows, config: { name: copy, type: csv, path: copy.csv } }\n";
    let yaml = pipeline(&order.declared(), "[k, d]", "auto", copy);
    let inputs = [("rows", csv.as_str())];
    let sinks = ["groups", "copy"];
    let ample = spilling_runs::run(root.path(), &yaml, &inputs, &sinks, None);
    assert_eq!(ample.spilled, 0);
    assert_eq!(ample.outputs["groups"].lines().count(), 26);
    let (capacity, spilled) = spilling_runs::spill(root.path(), &yaml, &inputs, &sinks);
    assert_eq!(spilled.outputs, ample.outputs);
    let again = spilling_runs::run(root.path(), &yaml, &inputs, &sinks, Some(capacity));
    assert_eq!(again.outputs, ample.outputs);
}
