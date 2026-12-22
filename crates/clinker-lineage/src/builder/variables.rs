//! Static authoring evidence for pipeline configuration variables.
//!
//! An occurrence is a lexical read of `$vars.key`. An impact is a possible
//! dependency of a field or step on that occurrence. These are separate so
//! one read in a local can feed several outputs, even in different roles.
//! This query neither evaluates CXL nor adds configuration to run events.

use super::{
    CompiledPlan, Direction, EdgeRef, ExecutionPlanDag, JoinSide, NodeIndex, PlanNode,
    QualifiedField, combine_sides, for_each_output_col, qualified_node, resolve_side,
};
use clinker_plan::config::{
    PipelineNode, node_header::NodeInput, pipeline_node::CxlFieldScope, scoped_var::ScopedVarType,
};
use cxl::ast::{EmitTarget, Expr, MapKey, Statement};
use cxl::lexer::Span;
use cxl::parser::Parser;
use std::collections::{BTreeMap, BTreeSet, HashMap};

/// The part played by an input at a particular use.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd)]
pub enum VariableRole {
    /// Supplies a result, including the operands of an emitted comparison.
    Value,
    /// Chooses a branch, a key, or which records participate.
    Control,
}

/// One direct reference. Offsets refer to decoded CXL, never YAML bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VariableRead {
    pub key: String,
    /// Escaped call-site path using the same naming rules as dataset bindings.
    pub node: String,
    /// Path in the node configuration, e.g. `config.cxl` or `config.where`.
    pub slot: String,
    /// Half-open UTF-8 byte offsets within the slot.
    pub span: Span,
    /// Destination of a field emit or a Reshape assignment.
    pub field: Option<String>,
    /// Syntactic role here. The downstream role can differ through a local.
    pub role: VariableRole,
    /// A result arm is conditional even if its contribution is a value.
    pub in_branch: bool,
}

/// A field or predicate that depends on one or more direct reads.
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd)]
pub struct VariableImpact {
    pub node: String,
    /// Named composition output, where applicable.
    pub port: Option<String>,
    /// Absent for a step-level consumer such as a filter.
    pub field: Option<String>,
}

/// Provenance of an impact. An occurrence can have both roles in one result.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd)]
pub struct VariableUse {
    /// Index in the owning snapshot's [VariableLineage::reads].
    pub read: usize,
    pub role: VariableRole,
    pub in_branch: bool,
}

/// A plan-local snapshot. Never combine read indices from different queries.
/// Empty results prove absence only when coverage is complete.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct VariableLineage {
    pub pipeline: String,
    /// May be all zeroes on in-memory plans. The caller owns draft identity.
    pub pipeline_hash: [u8; 32],
    pub channel_hash: Option<[u8; 32]>,
    /// Includes unused declarations. Defaults and override values stay private.
    pub declarations: BTreeMap<String, ScopedVarType>,
    pub reads: Vec<VariableRead>,
    pub impacts: BTreeMap<VariableImpact, BTreeSet<VariableUse>>,
    /// Qualified nodes where exact source or propagation evidence is missing.
    pub incomplete: BTreeSet<String>,
}

type Sources = BTreeSet<VariableUse>;
type Columns = BTreeMap<String, Sources>;
type Inputs = HashMap<QualifiedField, Sources>;

/// Analyze the selected, already compiled snapshot. No file, credential, or
/// record access. Storage grows with the plan and its dependency relationships.
///
/// Use [VariableLineage::reads] for direct navigation. For a field or step,
/// look up its [VariableImpact] and follow each [VariableUse::read] back to
/// that snapshot's occurrence. Control takes precedence along a path, while
/// distinct paths from the same occurrence can carry both roles.
///
/// [VariableLineage::incomplete] includes missing source mappings, unsupported
/// composition slots, wired or synthesized document sections, decomposed or unprojected
/// combines, and unsupported lowered expressions. Treat any
/// absence in a partial snapshot as unknown. Mutable state is outside scope.
pub fn variable_lineage(plan: &CompiledPlan) -> VariableLineage {
    let meta = &plan.config().pipeline;
    let mut result = VariableLineage {
        pipeline: meta.name.clone(),
        pipeline_hash: *plan.pipeline_hash(),
        channel_hash: plan.channel_identity().map(|c| c.content_hash),
        declarations: meta
            .vars
            .iter()
            .flatten()
            .map(|(k, v)| (k.clone(), v.var_type))
            .collect(),
        reads: Vec::new(),
        impacts: BTreeMap::new(),
        incomplete: BTreeSet::new(),
    };
    let mut fields = HashMap::new();
    for node in &plan.config().nodes {
        node.value.visit_cxl_fields(
            CxlFieldScope::TopLevel,
            node.referenced.span(),
            &mut |field| {
                fields
                    .entry(field.node_name.clone())
                    .or_insert_with(Vec::new)
                    .push(field);
            },
        );
    }
    let mut plain = PlainInputs::default();
    for entry in &plan.config().nodes {
        let node = &entry.value;
        match node {
            PipelineNode::Envelope { header, .. } => plain.input(node.name(), &header.body.value),
            PipelineNode::Composition { inputs, .. } => {
                for reference in inputs.values() {
                    plain.raw(node.name(), reference);
                }
            }
            PipelineNode::Merge { header, .. } => {
                for input in &header.inputs {
                    plain.input(node.name(), &input.value);
                }
            }
            PipelineNode::Combine { header, .. } => {
                for input in header.input.values() {
                    plain.input(node.name(), &input.value);
                }
            }
            _ => {
                if let Some(input) = node.primary_input() {
                    plain.input(node.name(), input);
                }
            }
        }
    }
    result.scope(plan, plan.dag(), "", HashMap::new(), &mut fields, &plain);
    // A rewritten or removed logical node must not silently disappear.
    for node in fields.keys() {
        result
            .incomplete
            .insert(qualified_node("", node).into_owned());
    }
    result
}

// Lowered edges can lose the port on a composition reference. Permit
// the runtime default only when every authored reference between the
// same two stages is bare. A mixed pair cannot be disambiguated by id.
#[derive(Default)]
struct PlainInputs<'a>(BTreeMap<(&'a str, &'a str), bool>);

impl<'a> PlainInputs<'a> {
    fn record(&mut self, consumer: &'a str, producer: &'a str, plain: bool) {
        self.0
            .entry((consumer, producer))
            .and_modify(|v| *v &= plain)
            .or_insert(plain);
    }

    fn raw(&mut self, consumer: &'a str, reference: &'a str) {
        match reference.split_once('.') {
            Some((producer, _)) => self.record(consumer, producer, false),
            None => self.record(consumer, reference, true),
        }
    }

    fn input(&mut self, consumer: &'a str, input: &'a NodeInput) {
        self.record(
            consumer,
            input.name(),
            matches!(input, NodeInput::Single(_)),
        );
    }

    fn permits(&self, consumer: &str, producer: &str) -> bool {
        self.0.get(&(consumer, producer)) == Some(&true)
    }
}

type Slots = HashMap<String, Vec<clinker_plan::config::pipeline_node::CxlBearingField>>;

fn route_alias(stage: &str, branches: &[String], default: &str, reference: Option<&str>) -> bool {
    reference
        .and_then(|r| r.strip_prefix(stage))
        .and_then(|suffix| suffix.strip_prefix('.'))
        .is_some_and(|port| port == default || branches.iter().any(|branch| branch == port))
}

#[derive(Default)]
struct Output {
    columns: Columns,
    // Keep unavailable aliases in the map so an unqualified read cannot
    // accidentally select the only remaining usable output.
    ports: BTreeMap<String, Option<Columns>>,
}

impl Output {
    fn get(&self, port: Option<&str>) -> Option<&Columns> {
        if self.ports.is_empty() {
            Some(&self.columns)
        } else if let Some(name) = port {
            self.ports.get(name)?.as_ref()
        } else if self.ports.len() == 1 {
            self.ports.values().next()?.as_ref()
        } else {
            None
        }
    }
}

impl VariableLineage {
    fn record(&mut self, node: &str, port: Option<&str>, field: Option<&str>, sources: &Sources) {
        if !sources.is_empty() {
            let target = VariableImpact {
                node: node.into(),
                port: port.map(str::to_owned),
                field: field.map(str::to_owned),
            };
            self.impacts.entry(target).or_default().extend(sources);
        }
    }

    fn control_columns<'a>(
        &mut self,
        node: &str,
        upstream: &Columns,
        keys: impl Iterator<Item = &'a str>,
    ) {
        self.record_controls(node, keys.filter_map(|key| upstream.get(key)));
    }

    fn record_controls<'a>(&mut self, node: &str, keys: impl Iterator<Item = &'a Sources>) {
        let controls = keys
            .flatten()
            .map(|dep| VariableUse {
                role: VariableRole::Control,
                ..*dep
            })
            .collect();
        self.record(node, None, None, &controls);
    }

    fn scope(
        &mut self,
        plan: &CompiledPlan,
        dag: &ExecutionPlanDag,
        path: &str,
        mut outputs: HashMap<NodeIndex, Output>,
        slots: &mut Slots,
        plain: &PlainInputs<'_>,
    ) -> HashMap<NodeIndex, Output> {
        for &idx in &dag.topo_order {
            let node = &dag.graph[idx];
            let name = qualified_node(path, node.name());
            let mut upstream = Columns::new();
            let mut ports = HashMap::new();
            let mut by_id = HashMap::new();
            let body = if let PlanNode::Envelope {
                header_input,
                synthesis,
                ..
            } = node
            {
                let source = super::envelope_body(dag, idx);
                // Body columns are known separately from header/footer effects.
                if source.is_none() || !header_input.is_empty() || synthesis.is_some() {
                    self.incomplete.insert(name.to_string());
                }
                source
            } else {
                None
            };
            for edge in dag.graph.edges_directed(idx, Direction::Incoming) {
                if matches!(node, PlanNode::Envelope { .. }) && Some(edge.source()) != body {
                    continue;
                }
                let producer = &dag.graph[edge.source()];
                let mut selected = edge.weight().producer_port.as_deref();
                if let PlanNode::Composition { body, .. } = producer
                    && let Some(bound) = plan.body_of(*body)
                {
                    let ports = &bound.output_port_to_node_idx;
                    let Some((first, terminal)) = ports.first() else {
                        self.incomplete.insert(name.to_string());
                        continue;
                    };
                    if selected.is_none() {
                        if (ports.len() > 1 && !plain.permits(node.name(), producer.name()))
                            || !ports.keys().eq(bound.output_port_rows.keys())
                            || ports.values().skip(1).any(|idx| idx == terminal)
                        {
                            self.incomplete.insert(name.to_string());
                            continue;
                        }
                        selected = Some(first.as_str());
                    }
                    // A local Cull alias still has column evidence, but the
                    // caller harvests an unqualified terminal. A removed
                    // branch cannot prove delivery to this consumer.
                    if let Some(port) = selected
                        && let Some(&idx) = ports.get(port)
                        && let PlanNode::Cull {
                            name: stage,
                            config,
                            ..
                        } = &bound.graph[idx]
                        && !bound.output_port_refs.get(port).is_some_and(|reference| {
                            reference == stage
                                || (config.removed_to != "main"
                                    && reference.strip_suffix(".main") == Some(stage.as_str()))
                        })
                    {
                        self.incomplete.insert(name.to_string());
                        continue;
                    }
                }
                let Some(columns) = outputs.get(&edge.source()).and_then(|o| o.get(selected))
                else {
                    self.incomplete.insert(name.to_string());
                    continue;
                };
                for (key, sources) in columns {
                    upstream.entry(key.clone()).or_default().extend(sources);
                }
                let id = dag.graph[edge.source()].id();
                if let Some(previous) = by_id.insert(id, columns)
                    && previous != columns
                    && matches!(node, PlanNode::Combine { .. })
                {
                    // A producer id alone cannot distinguish two output ports.
                    self.incomplete.insert(name.to_string());
                    by_id.remove(&id);
                }
                if let Some(port) = &edge.weight().port {
                    ports.insert(port, columns);
                }
            }
            let mut output = Output::default();
            if let PlanNode::Composition { body, .. } = node {
                if let Some(body) = plan.body_of(*body) {
                    let mut seed = HashMap::new();
                    for (port, cols) in ports {
                        if let Some(&src) = body.port_name_to_node_idx.get(port) {
                            seed.insert(
                                src,
                                Output {
                                    columns: cols.clone(),
                                    ..Default::default()
                                },
                            );
                        }
                    }
                    let mut inner_plain = PlainInputs::default();
                    for (consumer, refs) in &body.node_input_refs {
                        // A nested composition retains its primary input here,
                        // but not the original per-port bindings.
                        if body.name_to_idx.get(consumer).is_some_and(|&idx| {
                            matches!(body.graph[idx], PlanNode::Composition { .. })
                        }) {
                            continue;
                        }
                        for reference in refs {
                            inner_plain.raw(consumer, reference);
                        }
                    }
                    let inner = self.scope(
                        plan,
                        &ExecutionPlanDag::from_body(body),
                        &name,
                        seed,
                        &mut Slots::new(),
                        &inner_plain,
                    );
                    for (port, dest) in &body.output_port_to_node_idx {
                        let terminal = &body.graph[*dest];
                        let route = matches!(terminal, PlanNode::Route { .. });
                        let valid = match terminal {
                            PlanNode::Route {
                                name,
                                branches,
                                default,
                                ..
                            } => route_alias(
                                name,
                                branches,
                                default,
                                body.output_port_refs.get(port).map(String::as_str),
                            ),
                            _ => true,
                        };
                        let columns = inner.get(dest).and_then(|o| o.get(None)).filter(|_| valid);
                        if let Some(cols) = columns {
                            for (field, sources) in cols {
                                self.record(&name, Some(port), Some(field), sources);
                            }
                        } else {
                            self.incomplete.insert(name.to_string());
                        }
                        // A Route emits named branches only. The executor collects
                        // a bare terminal, so retain the alias evidence locally.
                        output
                            .ports
                            .insert(port.clone(), columns.filter(|_| !route).cloned());
                    }
                } else {
                    self.incomplete.insert(name.to_string());
                }
                outputs.insert(idx, output);
                continue;
            }
            let mut inputs = Inputs::new();
            if let PlanNode::Combine {
                resolved_column_map,
                driving_upstream,
                decomposed_from,
                ..
            } = node
            {
                let sides = combine_sides(dag, idx, resolved_column_map, *driving_upstream);
                for q in sides
                    .map
                    .keys()
                    .cloned()
                    .chain(sides.bare.keys().map(|s| QualifiedField::bare(s.as_str())))
                {
                    if let Some((side, index)) = resolve_side(&q, sides.map, &sides.bare)
                        && let Some((id, schema)) = match side {
                            JoinSide::Probe => sides.probe,
                            JoinSide::Build => sides.build,
                        }
                        && let Some(column) = schema.column_name(index as usize)
                        && let Some(origins) = by_id.get(&id).and_then(|cols| cols.get(column))
                    {
                        inputs.insert(q, origins.clone());
                    }
                }
                if decomposed_from.is_some() {
                    self.incomplete.insert(name.to_string());
                }
            } else {
                for (field, sources) in &upstream {
                    inputs.insert(QualifiedField::bare(field.as_str()), sources.clone());
                }
            }
            let mut emitted = Columns::new();
            if let Some(fields) = slots.remove(node.name()) {
                for field in fields {
                    // Use the effective source before predicate decomposition or
                    // aggregate lowering, so offsets refer to the editor's slot.
                    let parsed = Parser::parse(&field.source);
                    if !parsed.errors.is_empty() {
                        self.incomplete.insert(name.to_string());
                        continue;
                    }
                    let mut scan = Scan {
                        result: self,
                        node: &name,
                        slot: &field.surface,
                        inputs: &inputs,
                        source: Some(&field.source),
                    };
                    if field.surface == "config.cxl" {
                        scan.statements(&parsed.ast.statements, Columns::new(), &mut emitted);
                    } else if matches!(node, PlanNode::Reshape { .. }) {
                        scan.reshape(&parsed.ast.statements, &mut emitted);
                    } else {
                        scan.auxiliary(&parsed.ast.statements);
                    }
                }
            } else if !path.is_empty() {
                // Composition calls keep the typed program but do not retain the
                // caller's configuration node in the top-level document.
                let mut scan = Scan {
                    result: self,
                    node: &name,
                    slot: "config.cxl",
                    inputs: &inputs,
                    source: None,
                };
                match node {
                    PlanNode::Transform {
                        resolved: Some(payload),
                        ..
                    } => {
                        scan.statements(
                            &payload.typed.program.statements,
                            Columns::new(),
                            &mut emitted,
                        );
                        if !payload.validations.is_empty() || !payload.log.is_empty() {
                            self.incomplete.insert(name.to_string());
                        }
                    }
                    PlanNode::Combine { typed, .. } => {
                        if let Some(body) = typed {
                            scan.statements(&body.program.statements, Columns::new(), &mut emitted);
                        }
                        self.incomplete.insert(name.to_string());
                    }
                    PlanNode::Reshape { compiled_rules, .. } => {
                        for rule in compiled_rules.iter() {
                            scan.statements(
                                &rule.when.program.statements,
                                Columns::new(),
                                &mut Columns::new(),
                            );
                            for (field, program) in rule
                                .set
                                .iter()
                                .chain(rule.synth.iter().flat_map(|s| &s.overrides))
                            {
                                scan.assignment(field, &program.program.statements, &mut emitted);
                            }
                        }
                    }
                    PlanNode::Route {
                        branches,
                        branch_programs,
                        ..
                    } => {
                        // Lowering wraps each predicate in a filter. Its field
                        // reads select rows but never supply their values.
                        if branches.is_empty() || branches.len() != branch_programs.len() {
                            scan.result.incomplete.insert(name.to_string());
                        }
                        for program in branch_programs {
                            scan.route_condition(&program.program.statements);
                        }
                    }
                    PlanNode::Cull { .. } => {
                        // Aggregate extraction replaces arguments with slots.
                        // Resolve both binding arguments and residual reads.
                        if let Some(super::PredicateSupport::CullDrop(fields)) =
                            super::predicate_support(node)
                        {
                            self.control_columns(
                                &name,
                                &upstream,
                                fields.iter().map(|field| super::base_col(field)),
                            );
                        } else {
                            self.incomplete.insert(name.to_string());
                        }
                    }
                    PlanNode::Aggregation { typed, .. } => {
                        // The typed program precedes accumulator extraction. It
                        // retains filter, selector and branch roles per emit.
                        scan.statements(&typed.program.statements, Columns::new(), &mut emitted);
                    }
                    PlanNode::Transform { .. } => {
                        self.incomplete.insert(name.to_string());
                    }
                    _ => {}
                }
            }
            if let PlanNode::Transform {
                resolved: Some(payload),
                ..
            } = node
                && let Some(window) = &payload.analytic_window
            {
                // Window arguments alone cannot prove which rows contributed
                // to a value. Avoid guessing across a named lookup source.
                self.incomplete.insert(name.to_string());
                if window.source.is_none() && window.on.is_none() {
                    self.control_columns(
                        &name,
                        &upstream,
                        window
                            .group_by
                            .iter()
                            .map(String::as_str)
                            .chain(window.sort_by.iter().map(|key| key.field.as_str())),
                    );
                }
            }
            // Ordering controls the order of emitted rows. Cull still
            // evaluates removal predicates in arrival order.
            let grouping = match node {
                PlanNode::Reshape {
                    config, order_by, ..
                } => Some((&config.partition_by, order_by)),
                PlanNode::Cull {
                    config, order_by, ..
                } => Some((&config.partition_by, order_by)),
                _ => None,
            };
            if let Some((partition, order)) = grouping {
                self.control_columns(
                    &name,
                    &upstream,
                    partition
                        .iter()
                        .map(String::as_str)
                        .chain(order.iter().map(|key| key.field.as_str())),
                );
            }
            match node {
                PlanNode::Source { .. } => output = outputs.remove(&idx).unwrap_or_default(),
                PlanNode::Combine { typed, .. } => {
                    if typed.is_none() {
                        self.incomplete.insert(name.to_string());
                    }
                    output.columns = emitted;
                }
                PlanNode::Aggregation { compiled, .. } => {
                    self.control_columns(
                        &name,
                        &upstream,
                        compiled.group_by_fields.iter().map(String::as_str),
                    );
                    output.columns = emitted;
                }
                PlanNode::Reshape { .. } => {
                    // Every rule reads the original snapshot. Union writes only
                    // after evaluation so one rule cannot feed the next.
                    for_each_output_col(node, dag, |col| {
                        let mut deps = upstream.remove(col).unwrap_or_default();
                        deps.extend(emitted.remove(col).into_iter().flatten());
                        if !deps.is_empty() {
                            output.columns.insert(col.into(), deps);
                        }
                    });
                }
                PlanNode::Sink { resolved, .. } => {
                    let sink = resolved.as_deref().map(|payload| &payload.sink);
                    super::for_each_sink_column(node, dag, sink, |source, target| {
                        if let Some(deps) = upstream.get(source) {
                            output.columns.insert(target.into(), deps.clone());
                        }
                    });
                }
                _ => {
                    for_each_output_col(node, dag, |col| {
                        if let Some(deps) = emitted.remove(col).or_else(|| upstream.remove(col))
                            && !deps.is_empty()
                        {
                            output.columns.insert(col.into(), deps);
                        }
                    });
                }
            }
            for (field, sources) in &output.columns {
                self.record(&name, None, Some(field), sources);
            }
            outputs.insert(idx, output);
        }
        outputs
    }
}

#[derive(Clone, Copy)]
struct Context<'a> {
    field: Option<&'a str>,
    role: VariableRole,
    in_branch: bool,
}

impl<'a> Context<'a> {
    fn value(field: Option<&'a str>) -> Self {
        Self {
            field,
            role: VariableRole::Value,
            in_branch: false,
        }
    }
    fn control(self) -> Self {
        Self {
            role: VariableRole::Control,
            ..self
        }
    }
    fn branch(self) -> Self {
        Self {
            in_branch: true,
            ..self
        }
    }
}

struct Scan<'a> {
    result: &'a mut VariableLineage,
    node: &'a str,
    slot: &'a str,
    inputs: &'a Inputs,
    source: Option<&'a str>,
}

impl Scan<'_> {
    fn reshape(&mut self, stmts: &[Statement], emitted: &mut Columns) {
        let Some((_, property)) = self.slot.split_once(']') else {
            self.result.incomplete.insert(self.node.into());
            return;
        };
        if property == ".when" {
            self.auxiliary(stmts);
        } else if let Some(field) = property
            .strip_prefix(".mutate.set.")
            .or_else(|| property.strip_prefix(".synthesize.overrides."))
        {
            self.assignment(field, stmts, emitted);
        } else {
            self.result.incomplete.insert(self.node.into());
        }
    }

    fn assignment(&mut self, field: &str, stmts: &[Statement], emitted: &mut Columns) {
        // Top-level slots retain the raw expression. Bound rules wrap that
        // expression in a typed emit without a navigable source offset.
        let expr = match stmts {
            [Statement::ExprStmt { expr, .. }] => expr,
            [
                Statement::Emit {
                    target: EmitTarget::Field,
                    name,
                    expr,
                    ..
                },
            ] if name.as_ref() == field => expr,
            _ => {
                self.result.incomplete.insert(self.node.into());
                return;
            }
        };
        let deps = self.expression(expr, &Columns::new(), Context::value(Some(field)).branch());
        emitted.entry(field.into()).or_default().extend(deps);
    }

    fn route_condition(&mut self, statements: &[Statement]) {
        if let [Statement::Filter { predicate, .. }] = statements {
            self.step(predicate, &Columns::new(), Context::value(None).control());
        } else {
            self.result.incomplete.insert(self.node.into());
        }
    }

    fn auxiliary(&mut self, stmts: &[Statement]) {
        let ctx = if self.slot.starts_with("config.conditions.")
            || self.slot.starts_with("config.validations[")
            || self.slot.starts_with("config.log[")
            || (self.slot.starts_with("config.rules[")
                && self
                    .slot
                    .split_once(']')
                    .is_some_and(|(_, property)| matches!(property, ".when" | ".drop_group_when")))
            || self.slot == "config.where"
        {
            Context::value(None).control()
        } else {
            Context::value(None)
        };
        for stmt in stmts {
            if let Statement::ExprStmt { expr, .. } = stmt {
                self.step(expr, &Columns::new(), ctx);
            } else {
                self.result.incomplete.insert(self.node.into());
            }
        }
    }

    fn step(&mut self, expr: &Expr, env: &Columns, ctx: Context<'_>) {
        let sources = self.expression(expr, env, ctx);
        self.result.record(self.node, None, None, &sources);
    }

    fn statements(&mut self, stmts: &[Statement], mut env: Columns, emitted: &mut Columns) {
        let value = Context::value(None);
        for stmt in stmts {
            match stmt {
                Statement::Let { name, expr, .. } => {
                    let deps = self.expression(expr, &env, value);
                    env.insert(name.to_string(), deps);
                }
                Statement::Emit {
                    name,
                    expr,
                    target: EmitTarget::Field,
                    ..
                } => {
                    let deps = self.expression(expr, &env, Context::value(Some(name)));
                    emitted.insert(name.to_string(), deps);
                }
                Statement::Emit { expr, .. } | Statement::ExprStmt { expr, .. } => {
                    self.step(expr, &env, value)
                }
                Statement::Filter { predicate, .. } => self.step(predicate, &env, value.control()),
                Statement::Trace { guard, message, .. } => {
                    if let Some(guard) = guard {
                        self.step(guard, &env, value.control());
                    }
                    self.step(message, &env, value);
                }
                Statement::EmitEach {
                    binding,
                    source,
                    body,
                    ..
                }
                | Statement::ExplodeOuter {
                    binding,
                    source,
                    body,
                    ..
                } => {
                    let mut inner = env.clone();
                    let deps = self.expression(source, &env, value);
                    self.result
                        .record_controls(self.node, std::iter::once(&deps));
                    inner.insert(binding.to_string(), deps);
                    self.statements(body, inner, emitted);
                }
                Statement::UseStmt { .. } => {
                    // Imported helpers may depend on declarations outside this slot.
                    self.result.incomplete.insert(self.node.into());
                }
                Statement::Distinct { field, .. } => {
                    // The evaluator prefers locals for a named key. Bare
                    // distinct hashes the input row, excluding locals.
                    if let Some(key) = field {
                        let deps = env
                            .get(key.as_ref())
                            .or_else(|| self.inputs.get(&QualifiedField::bare(key.as_ref())));
                        self.result.record_controls(self.node, deps.into_iter());
                    } else {
                        self.result.record_controls(self.node, self.inputs.values());
                    }
                }
            }
        }
    }

    fn expression(&mut self, expr: &Expr, env: &Columns, ctx: Context<'_>) -> Sources {
        let mut out = Sources::new();
        self.visit(expr, env, ctx, &mut out);
        out
    }

    fn visit(&mut self, expr: &Expr, env: &Columns, ctx: Context<'_>, out: &mut Sources) {
        let mut add = |sources: Option<&Sources>| {
            out.extend(sources.into_iter().flatten().map(|dep| VariableUse {
                role: ctx.role.max(dep.role),
                in_branch: ctx.in_branch || dep.in_branch,
                ..*dep
            }));
        };
        match expr {
            Expr::VarsAccess { key, span, .. } => {
                if !self.result.declarations.contains_key(key.as_ref())
                    || span.start >= span.end
                    || self
                        .source
                        .and_then(|s| s.get(span.start as usize..span.end as usize))
                        .and_then(|v| v.strip_prefix("$vars."))
                        != Some(key.as_ref())
                {
                    self.result.incomplete.insert(self.node.into());
                    return;
                }
                out.insert(VariableUse {
                    read: self.result.reads.len(),
                    role: ctx.role,
                    in_branch: ctx.in_branch,
                });
                self.result.reads.push(VariableRead {
                    key: key.to_string(),
                    node: self.node.into(),
                    slot: self.slot.into(),
                    span: *span,
                    field: ctx.field.map(str::to_string),
                    role: ctx.role,
                    in_branch: ctx.in_branch,
                });
            }
            Expr::FieldRef { name, .. } => add(env
                .get(name.as_ref())
                .or_else(|| self.inputs.get(&QualifiedField::bare(name.as_ref())))),
            Expr::QualifiedFieldRef { parts, .. } => {
                if let [first, second, ..] = &parts[..] {
                    add(env.get(first.as_ref()).or_else(|| {
                        self.inputs
                            .get(&QualifiedField::qualified(first.as_ref(), second.as_ref()))
                            .or_else(|| self.inputs.get(&QualifiedField::bare(first.as_ref())))
                    }));
                }
            }
            Expr::Binary { lhs, rhs, .. } => {
                self.visit(lhs, env, ctx, out);
                self.visit(rhs, env, ctx, out);
            }
            Expr::Coalesce { lhs, rhs, .. } => {
                self.visit(lhs, env, ctx, out);
                self.visit(rhs, env, ctx.branch(), out);
            }
            Expr::Unary { operand, .. } => self.visit(operand, env, ctx, out),
            Expr::IfThenElse {
                condition,
                then_branch,
                else_branch,
                ..
            } => {
                self.visit(condition, env, ctx.control(), out);
                self.visit(then_branch, env, ctx.branch(), out);
                if let Some(other) = else_branch {
                    self.visit(other, env, ctx.branch(), out);
                }
            }
            Expr::Match { subject, arms, .. } => {
                if let Some(subject) = subject {
                    self.visit(subject, env, ctx.control(), out);
                }
                for arm in arms {
                    self.visit(&arm.pattern, env, ctx.control(), out);
                    self.visit(&arm.body, env, ctx.branch(), out);
                }
            }
            Expr::MethodCall {
                receiver,
                method,
                args,
                ..
            } => {
                self.visit(receiver, env, ctx, out);
                for arg in args {
                    // Only selector closures decide which existing values survive.
                    // A string find pattern is a regular argument. An array any
                    // predicate supplies the Boolean result, as in an emitted comparison.
                    let selects = matches!(method.as_ref(), "filter" | "find")
                        && matches!(arg, Expr::Closure { .. });
                    self.visit(arg, env, if selects { ctx.control() } else { ctx }, out);
                }
            }
            Expr::ArrayLiteral { elements, .. }
            | Expr::AggCall { args: elements, .. }
            | Expr::WindowCall { args: elements, .. } => {
                for item in elements {
                    self.visit(item, env, ctx, out);
                }
            }
            Expr::IndexAccess {
                receiver, index, ..
            } => {
                self.visit(receiver, env, ctx, out);
                self.visit(index, env, ctx.control(), out);
            }
            Expr::Closure { param, body, .. } => {
                let mut inner = env.clone();
                inner.insert(param.to_string(), Sources::new());
                self.visit(body, &inner, ctx, out);
            }
            Expr::MapLiteral { entries, .. } => {
                for entry in entries {
                    if let MapKey::Computed(key) = &entry.key {
                        self.visit(key, env, ctx.control(), out);
                    }
                    self.visit(&entry.value, env, ctx, out);
                }
            }
            Expr::ArrayComprehension {
                source,
                binding,
                predicate,
                item,
                ..
            } => {
                let mut inner = env.clone();
                let deps = self.expression(source, env, ctx);
                out.extend(deps.iter().map(|dep| VariableUse {
                    role: VariableRole::Control,
                    ..*dep
                }));
                inner.insert(binding.to_string(), deps);
                if let Some(pred) = predicate {
                    self.visit(pred, &inner, ctx.control(), out);
                }
                self.visit(item, &inner, ctx, out);
            }
            Expr::AggSlot { .. } | Expr::GroupKey { .. } => {
                self.result.incomplete.insert(self.node.into());
            }
            Expr::Literal { .. }
            | Expr::PipelineAccess { .. }
            | Expr::RecordAccess { .. }
            | Expr::SourceAccess { .. }
            | Expr::QualifiedSourceAccess { .. }
            | Expr::ConfigAccess { .. }
            | Expr::DocAccess { .. }
            | Expr::Now { .. }
            | Expr::Wildcard { .. } => {}
        }
    }
}

#[cfg(test)]
mod plain_input_tests {
    use super::{PlainInputs, route_alias};

    #[test]
    fn branch_programs_cannot_prove_authored_variable_offsets() {
        use super::{Inputs, Parser, Scan, ScopedVarType, VariableLineage};
        for source in ["filter k > $vars.limit", "emit k = k"] {
            let parsed = Parser::parse(source);
            assert!(parsed.errors.is_empty());
            let mut result = VariableLineage {
                pipeline: "test".into(),
                pipeline_hash: [0; 32],
                channel_hash: None,
                declarations: [("limit".into(), ScopedVarType::Int)].into(),
                reads: Vec::new(),
                impacts: Default::default(),
                incomplete: Default::default(),
            };
            Scan {
                result: &mut result,
                node: "child.screen",
                slot: "config.conditions.selected",
                inputs: &Inputs::new(),
                source: None,
            }
            .route_condition(&parsed.ast.statements);
            assert!(result.incomplete.contains("child.screen"));
            assert!(result.reads.is_empty());
            assert!(result.impacts.is_empty());
        }
    }

    #[test]
    fn only_declared_route_selectors_can_carry_local_evidence() {
        let valid = |reference| route_alias("screen", &["selected".into()], "other", reference);
        assert!(valid(Some("screen.selected")));
        assert!(valid(Some("screen.other")));
        for reference in [
            None,
            Some("screen"),
            Some("screens.selected"),
            Some("screen.unknown"),
            Some("screen.selected.other"),
        ] {
            assert!(!valid(reference));
        }
    }

    #[test]
    fn explicit_and_bare_references_cannot_share_default_evidence() {
        for refs in [["split", "split.second"], ["split.second", "split"]] {
            let mut inputs = PlainInputs::default();
            for reference in refs {
                inputs.raw("join", reference);
            }
            inputs.raw("sink", "split");
            assert!(!inputs.permits("join", "split"));
            assert!(inputs.permits("sink", "split"));
            assert!(!inputs.permits("unknown", "split"));
        }
    }
}
