//! TEMP views and triggers can span file boundaries. Keep those definitions
//! with the connection, never in a persistent schema.
use super::{
    ExecutionResult, Input, InputRows, Result, Statement, Value, error, parse_statement,
    resolve::Block,
};
use crate::{schema::TriggerSchema, sql::namespace::Site};
#[derive(Clone)]
pub(super) struct Definition {
    pub name: String,
    pub query: String,
    pub columns: Option<Vec<String>>,
    pub trigger: Option<TriggerSchema>,
    owner: String,
    table: String,
    sql: String,
}
impl Definition {
    pub fn row(&self) -> Vec<Value> {
        vec![
            Value::Text(
                if self.trigger.is_some() {
                    "trigger"
                } else {
                    "view"
                }
                .into(),
            ),
            Value::Text(self.name.clone()),
            Value::Text(self.table.clone()),
            Value::Integer(0),
            Value::Text(self.sql.clone()),
        ]
    }
}
impl Block<'_> {
    pub(super) fn definition(&mut self, cmd: &Input, t: &Site) -> Result<Option<ExecutionResult>> {
        let trigger = cmd.kind() == "trigger";
        if !trigger && cmd.kind() != "view" {
            return Ok(None);
        }
        let existing = self
            .definitions
            .iter()
            .position(|d| d.name.eq_ignore_ascii_case(&t.name) && d.trigger.is_some() == trigger);
        if cmd.w(0) == "drop"
            && let Some(i) = existing
        {
            self.definitions.remove(i);
            return Ok(Some(ExecutionResult::Ok));
        }
        if cmd.w(0) != "create" {
            return Ok(None);
        }
        if existing.is_some() {
            if cmd.words.iter().any(|w| w == "exists") {
                return Ok(Some(ExecutionResult::Ok));
            }
            return Err(error("temporary object already exists"));
        }
        let mut edits = vec![];
        if cmd.temp() {
            edits.push((1, 1, String::new()));
        }
        if t.schema.is_some() {
            edits.push((t.start, t.start + 1, String::new()));
        }
        let sql = cmd.render(&mut edits).replacen("  ", " ", 1);
        let mut def = Definition {
            name: t.name.clone(),
            table: t.name.clone(),
            sql,
            owner: String::new(),
            trigger: None,
            columns: None,
            query: String::new(),
        };
        if trigger {
            let on = cmd
                .words
                .iter()
                .position(|w| w == "on")
                .ok_or_else(|| error("missing ON"))?;
            let target = cmd.site(on + 1, true)?;
            let index = self.resolve(&target, "table")?;
            let table = self.txs[index]
                .catalog()
                .get_table(&target.name)
                .ok_or_else(|| error("missing trigger target"))?;
            if target.schema.is_some() {
                edits.push((target.start, target.start + 1, String::new()));
            }
            let Statement::CreateTrigger(body) = parse_statement(&cmd.render(&mut edits))? else {
                return Err(error("expected trigger"));
            };
            crate::schema::table::validate_trigger_def(&body, table)?;
            def.table = target.name;
            def.owner.clone_from(&self.names[index]);
            def.trigger = Some(TriggerSchema { def: *body });
        } else {
            let Statement::CreateView { columns, .. } = parse_statement(&cmd.normalized()?)? else {
                return Err(error("expected view"));
            };
            let pos = cmd
                .words
                .iter()
                .position(|w| w == "as")
                .ok_or_else(|| error("missing AS"))?;
            def.query = cmd.sql[cmd.tokens[pos].end..].trim().into();
            def.columns = columns;
        }
        self.definitions.push(def);
        Ok(Some(ExecutionResult::Ok))
    }

    pub(super) fn triggered(
        &mut self,
        dest: usize,
        sql: &str,
        params: &[Value],
        inputs: &[InputRows],
    ) -> Result<ExecutionResult> {
        let triggers = self
            .definitions
            .iter()
            .filter(|d| d.owner == self.names[dest])
            .filter_map(|d| d.trigger.clone())
            .collect();
        self.txs[dest].install(triggers);
        let result = self.txs[dest].exec(sql, params, inputs);
        let actions = self.txs[dest].drain();
        let result = result?;
        for stmt in actions {
            let to = match &stmt {
                Statement::Insert { table, .. }
                | Statement::Update { table, .. }
                | Statement::Delete { table, .. } => self.find(table, "table"),
                _ => dest,
            };
            self.txs[to].action(stmt)?;
        }
        Ok(result)
    }
}
