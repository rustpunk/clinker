//! Private finite-group evaluation. No publishing context or DLQ.
use super::*;
use crate::preview::Error;
use cxl::ast::{BinOp, EmitTarget, Expr, LiteralValue, Statement};
use cxl::resolve::ResolvedBinding;

type Arrival = (Record, (SourceRowId, Option<u64>));

pub(crate) fn key_bytes(row: &Record, fields: &[String]) -> Result<usize, Error> {
    fields.iter().try_fold(0usize, |bytes, field| {
        let extra = match row.get(field) {
            Some(Value::String(v)) => v.len(),
            None | Some(Value::Map(_) | Value::Array(_)) => return Err(Error::Incompatible),
            _ => 0,
        };
        bytes
            .checked_add(size_of::<GroupByKey>())
            .and_then(|b| b.checked_add(extra))
            .ok_or(Error::Budget)
    })
}

pub(crate) fn key(row: &Record, fields: &[String]) -> Vec<GroupByKey> {
    partition_key(row, fields)
}

// Only scalar comparisons with literal assignments have an accounted
// expansion here. Refuse all other programs before any group is collected.
pub(crate) fn cache_bytes(node: &PlanNode) -> Result<usize, Error> {
    let mut cache = 0usize;
    let PlanNode::Reshape { compiled_rules, .. } = node else {
        return Err(Error::Unsupported);
    };
    for rule in compiled_rules.iter() {
        let [
            Statement::Filter {
                predicate:
                    Expr::Binary {
                        lhs,
                        rhs,
                        op: BinOp::Eq | BinOp::Neq | BinOp::Gt | BinOp::Gte | BinOp::Lt | BinOp::Lte,
                        ..
                    },
                ..
            },
        ] = rule.when.program.statements.as_slice()
        else {
            return Err(Error::Unsupported);
        };
        // One storage type per evaluator. Budget a four-bucket TypeId
        // table plus the boxed program, statement and scalar closures.
        // Include owned text independently of the immutable typed AST.
        let evaluator = 4 * size_of::<(std::any::TypeId, Box<dyn std::any::Any>, usize)>()
            + 6 * size_of::<(Value, String, usize)>();
        cache = cache.saturating_add(evaluator);
        for expr in [lhs.as_ref(), rhs.as_ref()] {
            match expr {
                Expr::Literal {
                    value: LiteralValue::String(value),
                    ..
                } => {
                    cache = cache.saturating_add(value.len());
                }
                Expr::Literal { .. } => {}
                Expr::FieldRef { node_id, name, .. }
                    if matches!(
                        rule.when.bindings.get(node_id.0 as usize),
                        Some(Some(ResolvedBinding::Field(_)))
                    ) =>
                {
                    cache = cache.saturating_add(name.len())
                }
                _ => return Err(Error::Unsupported),
            }
        }
        for (field, program) in rule
            .set
            .iter()
            .chain(rule.synth.iter().flat_map(|s| &s.overrides))
        {
            let [
                Statement::Emit {
                    target: EmitTarget::Field,
                    expr: Expr::Literal { value, .. },
                    ..
                },
            ] = program.program.statements.as_slice()
            else {
                return Err(Error::Unsupported);
            };
            cache = cache.saturating_add(evaluator).saturating_add(field.len());
            if let LiteralValue::String(text) = value {
                cache = cache.saturating_add(text.len());
            }
        }
    }
    Ok(cache)
}

// One evaluator per dispatch, just like the live operator. The admitted
// expressions have no distinct state, windows or cross-partition variables.
pub(crate) struct Evaluator<'a> {
    name: &'a str,
    schema: &'a SharedStorage<Schema>,
    fields: Vec<SortField>,
    order: Option<ResolvedSortKeys>,
    rules: Vec<CompiledRule>,
    per_row: usize,
    copies: usize,
    _charge: crate::pipeline::memory::ledger::Grant,
}

impl<'a> Evaluator<'a> {
    pub(crate) fn bind(node: &'a PlanNode, budget: &MemoryArbitrator) -> Result<Self, Error> {
        let PlanNode::Reshape {
            name,
            compiled_rules,
            output_schema,
            order_by,
            ..
        } = node
        else {
            return Err(Error::Unsupported);
        };
        // Account for both authored sort keys and their resolved names and indices.
        let mut bytes = order_by.iter().fold(cache_bytes(node)?, |sum, field| {
            sum.saturating_add(size_of::<SortField>() + 2 * size_of::<usize>())
                .saturating_add(field.field.len())
                .saturating_add(size_of::<SortField>())
                .saturating_add(field.field.len())
        });
        let mut per_row = 2 * size_of::<Arrival>()
            + size_of::<HashMap<String, (Value, String)>>()
            + size_of::<Vec<String>>();
        let mut copies = 1usize;
        for rule in compiled_rules.iter() {
            copies = copies.saturating_add(usize::from(rule.synth.is_some()));
            bytes = bytes
                .saturating_add(size_of::<CompiledRule>())
                .saturating_add(rule.name.len());
            let label = name.len().saturating_add(rule.name.len()).saturating_add(2);
            per_row = per_row
                .saturating_add(4 * size_of::<String>())
                .saturating_add(label.saturating_mul(3));
            for (field, program) in rule
                .set
                .iter()
                .chain(rule.synth.iter().flat_map(|s| &s.overrides))
            {
                bytes = bytes
                    .saturating_add(size_of::<(String, ProgramEvaluator)>())
                    .saturating_add(field.len());
                let literal = match program.program.statements.as_slice() {
                    [
                        Statement::Emit {
                            expr:
                                Expr::Literal {
                                    value: LiteralValue::String(value),
                                    ..
                                },
                            ..
                        },
                    ] => value.len(),
                    _ => 0,
                };
                per_row = per_row
                    .saturating_add(4 * size_of::<(String, Value, String, usize)>())
                    .saturating_add(field.len())
                    .saturating_add(rule.name.len())
                    .saturating_add(literal.saturating_mul(2));
            }
        }
        let row = output_schema
            .column_count()
            .saturating_mul(size_of::<Value>());
        per_row = per_row
            .saturating_add(copies.saturating_mul((8 * size_of::<Arrival>()).saturating_add(row)));
        let charge = budget
            .reserve(
                bytes as u64,
                crate::pipeline::memory::ledger::Requester::governed(),
            )
            .map_err(|_| Error::Budget)?;
        Ok(Self {
            name,
            schema: output_schema,
            fields: order_by.iter().map(SortField::from).collect(),
            rules: build_rules(compiled_rules),
            order: None,
            per_row,
            copies,
            _charge: charge,
        })
    }

    // Include all child rows even when the predicate only matches a few.
    pub(crate) fn workspace_bytes(&self, count: usize, heap: usize) -> Result<usize, Error> {
        self.per_row
            .checked_mul(count)
            .and_then(|b| b.checked_add(heap.checked_mul(self.copies.checked_add(1)?)?))
            .ok_or(Error::Budget)
    }

    pub(crate) fn evaluate(
        &mut self,
        base: &EvalContext<'_>,
        mut rows: Vec<Arrival>,
    ) -> Result<Vec<Arrival>, Error> {
        order_group(&mut rows, &self.fields, &mut self.order);
        let mut out = Vec::new();
        if process_group(
            base,
            self.name,
            &mut self.rules,
            self.schema,
            rows,
            &mut out,
        )
        .map_err(|_| Error::Execution)?
        .is_some()
        {
            return Err(Error::Execution);
        }
        Ok(out)
    }
}
