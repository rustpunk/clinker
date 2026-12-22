//! Private evaluation on a complete, authenticated group. Do not open a
//! dataset, route a DLQ or publish a decision outside the batch.
use super::*;
use crate::preview::Error;
use clinker_record::accumulator::AggregateType;
use cxl::ast::{BinOp, Expr, LiteralValue};
use cxl::eval::EvalContext;
use cxl::plan::BindingArg;

type Arrival = (Record, (SourceRowId, Option<u64>));

pub(crate) struct Evaluator<'a> {
    name: &'a str,
    config: &'a CullBody,
    compiled: &'a Arc<cxl::plan::CompiledAggregate>,
    typed: &'a Arc<cxl::typecheck::TypedProgram>,
    fields: Vec<SortField>,
    order: Option<ResolvedSortKeys>,
    charge: crate::pipeline::memory::ledger::Grant,
}

// Admit only one fixed-size count(*) accumulator with a direct threshold.
// No arbitrary scalar calls, retraction history or input-dependent state.
pub(crate) fn check(plan: &cxl::plan::CompiledAggregate) -> Result<(), Error> {
    let ([binding], [emit]) = (plan.bindings.as_slice(), plan.emits.as_slice()) else {
        return Err(Error::Unsupported);
    };
    let Expr::Binary {
        lhs,
        rhs,
        op: BinOp::Eq | BinOp::Neq | BinOp::Gt | BinOp::Gte | BinOp::Lt | BinOp::Lte,
        ..
    } = &emit.residual
    else {
        return Err(Error::Unsupported);
    };
    if plan.pre_agg_filter.is_some()
        || plan.requires_buffer_mode
        || plan.requires_lineage
        || !matches!(binding.arg, BindingArg::Wildcard)
        || !matches!(binding.acc_type, AggregateType::Count { count_all: true })
        || !matches!(lhs.as_ref(), Expr::AggSlot { slot: 0, .. })
        || !matches!(
            rhs.as_ref(),
            Expr::Literal {
                value: LiteralValue::Int(_),
                ..
            }
        )
        || emit.output_name.as_ref() != DROP_DECISION_COLUMN
    {
        return Err(Error::Unsupported);
    }
    Ok(())
}

impl<'a> Evaluator<'a> {
    pub(crate) fn bind(node: &'a PlanNode, budget: &MemoryArbitrator) -> Result<Self, Error> {
        let PlanNode::Cull {
            name,
            config,
            compiled,
            typed,
            order_by,
            ..
        } = node
        else {
            return Err(Error::Unsupported);
        };
        check(compiled)?;
        if compiled.group_by_fields != config.partition_by {
            return Err(Error::Incompatible);
        }
        // One active accumulator, two synthetic schemas, copied column
        // labels, and the resolved ordering for this dispatch.
        let bytes = config
            .partition_by
            .iter()
            .chain(order_by.iter().map(|o| &o.field))
            .try_fold(16 * 1024usize + name.len(), |sum, field| {
                sum.checked_add(
                    field
                        .len()
                        .checked_add(size_of::<(Value, String, usize)>())?
                        .checked_mul(16)?,
                )
            })
            .ok_or(Error::Budget)?;
        let charge = budget
            .reserve(bytes as u64, Requester::governed())
            .map_err(|_| Error::Budget)?;
        Ok(Self {
            name,
            config,
            compiled,
            typed,
            fields: order_by.iter().map(SortField::from).collect(),
            order: None,
            charge,
        })
    }

    pub(crate) fn key(&self, row: &Record) -> Result<Vec<GroupByKey>, Error> {
        partition_key(self.name, row, &self.config.partition_by).map_err(|_| Error::Incompatible)
    }

    pub(crate) fn workspace_bytes(&self, count: usize, heap: usize) -> Result<usize, Error> {
        count
            .checked_mul(2 * size_of::<Arrival>())
            .and_then(|b| b.checked_add(heap.checked_mul(4)?))
            .ok_or(Error::Budget)
    }

    pub(crate) fn decide(
        &mut self,
        group: &mut [Arrival],
        key: &[GroupByKey],
        budget: &Arc<MemoryArbitrator>,
        base: &EvalContext<'_>,
        poll: &dyn Fn() -> Result<(), Error>,
    ) -> Result<bool, Error> {
        let mut stream =
            decision_aggregate(self.name, self.config, self.compiled, self.typed, budget);
        for (row, (id, _)) in group.iter() {
            poll()?;
            let ctx = EvalContext {
                doc_ctx: row.doc_ctx(),
                source_row: id.ordinal(),
                ..*base
            };
            stream
                .add_record(row, *id, &ctx)
                .map_err(|_| Error::Execution)?;
        }
        // Even a fixed-size aggregate must fit its reserved workspace.
        // Check the actual allocated table before materializing its result.
        if stream.estimated_memory_bytes() > self.charge.bytes() {
            return Err(Error::Budget);
        }
        let mut result = Vec::new();
        stream
            .finalize(base, &mut result)
            .map_err(|_| Error::Execution)?;
        let [(decision, _)] = result.as_slice() else {
            return Err(Error::Incomplete);
        };
        if self.key(decision)? != key {
            return Err(Error::Incompatible);
        }
        let Some(Value::Bool(removed)) = decision.get(DROP_DECISION_COLUMN) else {
            return Err(Error::Incomplete);
        };
        order_group(group, &self.fields, &mut self.order);
        Ok(*removed)
    }
}
