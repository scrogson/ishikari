//! Database storage for workflow executions.
//!
//! Persists workflow and node execution state to PostgreSQL.

use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use super::types::{ExecutionStatus, NodeData, NodeExecution, NodeStatus, WorkflowExecution};

/// Storage for workflow executions.
pub struct ExecutionStorage {
    pool: PgPool,
    schema: Option<String>,
}

impl ExecutionStorage {
    /// Create a new execution storage.
    pub fn new(pool: PgPool) -> Self {
        Self { pool, schema: None }
    }

    /// Set the database schema for multi-tenancy.
    ///
    /// Panics unless `schema` is [valid](crate::migrations::is_valid_schema).
    pub fn schema(mut self, schema: impl Into<String>) -> Self {
        self.schema = Some(crate::migrations::checked_schema(schema));
        self
    }

    fn table_name(&self, table: &str) -> String {
        match &self.schema {
            Some(schema) => format!("{}.{}", schema, table),
            None => table.to_string(),
        }
    }

    // ===== Workflow Run Operations =====

    /// Create a new workflow run.
    pub async fn create_workflow_run(
        &self,
        execution_id: Uuid,
        definition_id: i64,
        definition_name: &str,
        definition_version: i32,
        workflow_id: i64,
        inputs: &Value,
    ) -> Result<i64, sqlx::Error> {
        let query = format!(
            r#"
            INSERT INTO {} (
                execution_id, definition_id, definition_name, definition_version,
                workflow_id, inputs, status, started_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, 'running', NOW())
            RETURNING id
            "#,
            self.table_name("ishikari_workflow_runs")
        );

        let row: (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(query.as_str()))
            .bind(execution_id)
            .bind(definition_id)
            .bind(definition_name)
            .bind(definition_version)
            .bind(workflow_id)
            .bind(inputs)
            .fetch_one(&self.pool)
            .await?;

        Ok(row.0)
    }

    /// Get a workflow run by execution ID.
    pub async fn get_workflow_run_by_execution_id(
        &self,
        execution_id: Uuid,
    ) -> Result<Option<WorkflowRunRow>, sqlx::Error> {
        let query = format!(
            r#"
            SELECT id, execution_id, definition_id, definition_name, definition_version,
                   workflow_id, inputs, status, outputs, error, started_at, completed_at, created_at
            FROM {}
            WHERE execution_id = $1
            "#,
            self.table_name("ishikari_workflow_runs")
        );

        sqlx::query_as(sqlx::AssertSqlSafe(query.as_str()))
            .bind(execution_id)
            .fetch_optional(&self.pool)
            .await
    }

    /// Update workflow run status.
    pub async fn update_workflow_run_status(
        &self,
        workflow_run_id: i64,
        status: ExecutionStatus,
    ) -> Result<(), sqlx::Error> {
        let query = format!(
            "UPDATE {} SET status = $1 WHERE id = $2",
            self.table_name("ishikari_workflow_runs")
        );

        sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
            .bind(status.to_string())
            .bind(workflow_run_id)
            .execute(&self.pool)
            .await?;

        Ok(())
    }

    /// Complete a workflow run successfully, while it is running: a run that failed or was
    /// cancelled stays so.
    pub async fn complete_workflow_run(
        &self,
        workflow_run_id: i64,
        outputs: &Value,
    ) -> Result<(), sqlx::Error> {
        let query = format!(
            r#"
            UPDATE {}
            SET status = 'completed', outputs = $1, completed_at = NOW()
            WHERE id = $2 AND status = 'running'
            "#,
            self.table_name("ishikari_workflow_runs")
        );

        sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
            .bind(outputs)
            .bind(workflow_run_id)
            .execute(&self.pool)
            .await?;

        Ok(())
    }

    /// Fail a workflow run, while it is running: a finished run keeps how it finished.
    pub async fn fail_workflow_run(
        &self,
        workflow_run_id: i64,
        error: &str,
    ) -> Result<(), sqlx::Error> {
        let query = format!(
            r#"
            UPDATE {}
            SET status = 'failed', error = $1, completed_at = NOW()
            WHERE id = $2 AND status = 'running'
            "#,
            self.table_name("ishikari_workflow_runs")
        );

        sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
            .bind(error)
            .bind(workflow_run_id)
            .execute(&self.pool)
            .await?;

        Ok(())
    }

    /// Cancel a workflow run, while it is running.
    pub async fn cancel_workflow_run(&self, workflow_run_id: i64) -> Result<(), sqlx::Error> {
        let query = format!(
            r#"
            UPDATE {}
            SET status = 'cancelled', completed_at = NOW()
            WHERE id = $1 AND status = 'running'
            "#,
            self.table_name("ishikari_workflow_runs")
        );

        sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
            .bind(workflow_run_id)
            .execute(&self.pool)
            .await?;

        Ok(())
    }

    // ===== Node Execution Operations =====

    /// Create a node execution record.
    pub async fn create_node_execution(
        &self,
        workflow_run_id: i64,
        node_id: &str,
        node_type: &str,
        inputs: &Value,
    ) -> Result<i64, sqlx::Error> {
        let query = format!(
            r#"
            INSERT INTO {} (workflow_run_id, node_id, node_type, status, inputs)
            VALUES ($1, $2, $3, 'pending', $4)
            RETURNING id
            "#,
            self.table_name("ishikari_node_executions")
        );

        let row: (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(query.as_str()))
            .bind(workflow_run_id)
            .bind(node_id)
            .bind(node_type)
            .bind(inputs)
            .fetch_one(&self.pool)
            .await?;

        Ok(row.0)
    }

    /// Mark a node as started.
    pub async fn start_node_execution(
        &self,
        workflow_run_id: i64,
        node_id: &str,
    ) -> Result<(), sqlx::Error> {
        let query = format!(
            r#"
            UPDATE {}
            SET status = 'running', started_at = NOW()
            WHERE workflow_run_id = $1 AND node_id = $2
            "#,
            self.table_name("ishikari_node_executions")
        );

        sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
            .bind(workflow_run_id)
            .bind(node_id)
            .execute(&self.pool)
            .await?;

        Ok(())
    }

    /// Complete a node execution successfully.
    pub async fn complete_node_execution(
        &self,
        workflow_run_id: i64,
        node_id: &str,
        output: &Value,
        duration_ms: i64,
    ) -> Result<(), sqlx::Error> {
        let query = format!(
            r#"
            UPDATE {}
            SET status = 'completed', output = $1, duration_ms = $2, completed_at = NOW()
            WHERE workflow_run_id = $3 AND node_id = $4
            "#,
            self.table_name("ishikari_node_executions")
        );

        sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
            .bind(output)
            .bind(duration_ms)
            .bind(workflow_run_id)
            .bind(node_id)
            .execute(&self.pool)
            .await?;

        Ok(())
    }

    /// Fail a node execution.
    pub async fn fail_node_execution(
        &self,
        workflow_run_id: i64,
        node_id: &str,
        error: &str,
        duration_ms: i64,
    ) -> Result<(), sqlx::Error> {
        let query = format!(
            r#"
            UPDATE {}
            SET status = 'failed', error = $1, duration_ms = $2, completed_at = NOW()
            WHERE workflow_run_id = $3 AND node_id = $4
            "#,
            self.table_name("ishikari_node_executions")
        );

        sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
            .bind(error)
            .bind(duration_ms)
            .bind(workflow_run_id)
            .bind(node_id)
            .execute(&self.pool)
            .await?;

        Ok(())
    }

    /// Skip a node execution.
    pub async fn skip_node_execution(
        &self,
        workflow_run_id: i64,
        node_id: &str,
        reason: &str,
    ) -> Result<(), sqlx::Error> {
        let query = format!(
            r#"
            UPDATE {}
            SET status = 'skipped', skip_reason = $1, completed_at = NOW()
            WHERE workflow_run_id = $2 AND node_id = $3
            "#,
            self.table_name("ishikari_node_executions")
        );

        sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
            .bind(reason)
            .bind(workflow_run_id)
            .bind(node_id)
            .execute(&self.pool)
            .await?;

        Ok(())
    }

    /// Increment retry count for a node.
    pub async fn increment_node_retry(
        &self,
        workflow_run_id: i64,
        node_id: &str,
    ) -> Result<i32, sqlx::Error> {
        let query = format!(
            r#"
            UPDATE {}
            SET retry_count = retry_count + 1, status = 'pending', started_at = NULL
            WHERE workflow_run_id = $1 AND node_id = $2
            RETURNING retry_count
            "#,
            self.table_name("ishikari_node_executions")
        );

        let row: (i32,) = sqlx::query_as(sqlx::AssertSqlSafe(query.as_str()))
            .bind(workflow_run_id)
            .bind(node_id)
            .fetch_one(&self.pool)
            .await?;

        Ok(row.0)
    }

    /// Get all node executions for a workflow run.
    pub async fn get_node_executions(
        &self,
        workflow_run_id: i64,
    ) -> Result<Vec<NodeExecutionRow>, sqlx::Error> {
        let query = format!(
            r#"
            SELECT id, workflow_run_id, node_id, node_type, status, inputs, output,
                   error, skip_reason, retry_count, started_at, completed_at, duration_ms, created_at
            FROM {}
            WHERE workflow_run_id = $1
            ORDER BY created_at
            "#,
            self.table_name("ishikari_node_executions")
        );

        sqlx::query_as(sqlx::AssertSqlSafe(query.as_str()))
            .bind(workflow_run_id)
            .fetch_all(&self.pool)
            .await
    }

    // ===== Node Output Operations =====

    /// Get a node's output from node executions.
    pub async fn get_node_output(
        &self,
        workflow_run_id: i64,
        node_id: &str,
    ) -> Result<Option<Value>, sqlx::Error> {
        let query = format!(
            "SELECT output FROM {} WHERE workflow_run_id = $1 AND node_id = $2 AND status = 'completed' AND output IS NOT NULL",
            self.table_name("ishikari_node_executions")
        );

        let row: Option<(Value,)> = sqlx::query_as(sqlx::AssertSqlSafe(query.as_str()))
            .bind(workflow_run_id)
            .bind(node_id)
            .fetch_optional(&self.pool)
            .await?;

        Ok(row.map(|(v,)| v))
    }

    /// Get all node outputs for a workflow run from node executions.
    pub async fn get_all_node_outputs(
        &self,
        workflow_run_id: i64,
    ) -> Result<std::collections::HashMap<String, NodeData>, sqlx::Error> {
        let query = format!(
            "SELECT node_id, output FROM {} WHERE workflow_run_id = $1 AND status = 'completed' AND output IS NOT NULL",
            self.table_name("ishikari_node_executions")
        );

        let rows: Vec<(String, Value)> = sqlx::query_as(sqlx::AssertSqlSafe(query.as_str()))
            .bind(workflow_run_id)
            .fetch_all(&self.pool)
            .await?;

        Ok(rows
            .into_iter()
            .map(|(node_id, output)| (node_id, NodeData::Json(output)))
            .collect())
    }

    // ===== Runs of Definitions =====

    /// A run, with the definition it runs.
    pub(crate) async fn run_definition(
        &self,
        workflow_run_id: i64,
    ) -> Result<Option<RunDefinition>, sqlx::Error> {
        let query = format!(
            r#"
            SELECT r.execution_id, r.created_at, r.inputs, r.module_versions, d.input_schema,
                   d.nodes, d.output_schema
            FROM {} r
            JOIN {} d ON d.id = r.definition_id
            WHERE r.id = $1
            "#,
            self.table_name("ishikari_workflow_runs"),
            self.table_name("ishikari_workflow_definitions")
        );

        sqlx::query_as(sqlx::AssertSqlSafe(query.as_str()))
            .bind(workflow_run_id)
            .fetch_optional(&self.pool)
            .await
    }

    /// Keep `version` as the version of the module `module` the run's nodes run, unless it
    /// keeps one already: the version it keeps.
    pub(crate) async fn pin_run_module(
        &self,
        workflow_run_id: i64,
        module: &str,
        version: i32,
    ) -> Result<i32, sqlx::Error> {
        let query = format!(
            "UPDATE {} SET module_versions = CASE WHEN jsonb_exists(module_versions, $2) \
             THEN module_versions ELSE module_versions || jsonb_build_object($2, $3::int) END \
             WHERE id = $1 RETURNING (module_versions->>$2)::int",
            self.table_name("ishikari_workflow_runs")
        );
        sqlx::query_scalar(sqlx::AssertSqlSafe(query.as_str()))
            .bind(workflow_run_id)
            .bind(module)
            .bind(version)
            .fetch_one(&self.pool)
            .await
    }

    /// Keep `version` as the version of its module the job `job_id` runs, in its `meta`
    /// ([`MODULE_VERSION`]), unless it keeps one already: the version it keeps.
    pub(crate) async fn pin_job_module(
        &self,
        job_id: i64,
        version: i32,
    ) -> Result<i32, sqlx::Error> {
        let query = format!(
            "UPDATE {} SET meta = CASE WHEN jsonb_exists(COALESCE(meta, '{{}}'), $2) THEN meta \
             ELSE COALESCE(meta, '{{}}') || jsonb_build_object($2, $3::int) END \
             WHERE id = $1 RETURNING (meta->>$2)::int",
            self.table_name("ishikari_jobs")
        );
        sqlx::query_scalar(sqlx::AssertSqlSafe(query.as_str()))
            .bind(job_id)
            .bind(MODULE_VERSION)
            .bind(version)
            .fetch_one(&self.pool)
            .await
    }

    /// Record how a node's execution ended, whether or not the run has a row for the node yet:
    /// a run the admin started has none until its nodes run. With a claim, only while the
    /// node's job is still executing on it (as its outcome is written): a run whose job was
    /// cancelled, rescued or retried meanwhile records nothing. The job's row is locked to check
    /// it, so a cancel or rescue being written is waited for and seen. Whether it was recorded.
    pub(crate) async fn record_node_execution(
        &self,
        record: &NodeRecord<'_>,
    ) -> Result<bool, sqlx::Error> {
        let query = format!(
            r#"
            WITH claimed AS (
                SELECT 1 FROM {jobs}
                WHERE id = $11 AND state = 'executing' AND claims = $12
                FOR SHARE
            )
            INSERT INTO {nodes} (
                workflow_run_id, node_id, node_type, status, inputs, output, error, skip_reason,
                retry_count, duration_ms, started_at, completed_at
            )
            SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10::bigint,
                   NOW() - make_interval(secs => $10::bigint::float8 / 1000), NOW()
            WHERE $11::bigint IS NULL OR EXISTS (SELECT 1 FROM claimed)
            ON CONFLICT (workflow_run_id, node_id) DO UPDATE SET
                node_type = EXCLUDED.node_type,
                status = EXCLUDED.status,
                inputs = EXCLUDED.inputs,
                output = EXCLUDED.output,
                error = EXCLUDED.error,
                skip_reason = EXCLUDED.skip_reason,
                retry_count = EXCLUDED.retry_count,
                duration_ms = EXCLUDED.duration_ms,
                started_at = EXCLUDED.started_at,
                completed_at = EXCLUDED.completed_at
            "#,
            nodes = self.table_name("ishikari_node_executions"),
            jobs = self.table_name("ishikari_jobs"),
        );

        let (job, claims) = record.claim.unzip();
        let done = sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
            .bind(record.workflow_run_id)
            .bind(record.node_id)
            .bind(record.node_type)
            .bind(record.status.to_string())
            .bind(record.inputs)
            .bind(record.output)
            .bind(record.error)
            .bind(record.skip_reason)
            .bind(record.retry_count)
            .bind(record.duration_ms)
            .bind(job)
            .bind(claims)
            .execute(&self.pool)
            .await?;

        Ok(done.rows_affected() == 1)
    }

    /// The nodes the run skipped.
    pub(crate) async fn skipped_nodes(
        &self,
        workflow_run_id: i64,
    ) -> Result<std::collections::HashSet<String>, sqlx::Error> {
        let query = format!(
            "SELECT node_id FROM {} WHERE workflow_run_id = $1 AND status = 'skipped'",
            self.table_name("ishikari_node_executions")
        );

        let rows: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(query.as_str()))
            .bind(workflow_run_id)
            .fetch_all(&self.pool)
            .await?;
        Ok(rows.into_iter().collect())
    }

    /// How many of `node_ids` the run has completed or skipped.
    pub(crate) async fn count_finished_nodes(
        &self,
        workflow_run_id: i64,
        node_ids: &[String],
    ) -> Result<i64, sqlx::Error> {
        let query = format!(
            "SELECT count(*) FROM {} WHERE workflow_run_id = $1 AND node_id = ANY($2) \
             AND status IN ('completed', 'skipped')",
            self.table_name("ishikari_node_executions")
        );

        sqlx::query_scalar(sqlx::AssertSqlSafe(query.as_str()))
            .bind(workflow_run_id)
            .bind(node_ids)
            .fetch_one(&self.pool)
            .await
    }
}

/// The key in a module job's `meta` of the version of its module it runs.
pub(crate) const MODULE_VERSION: &str = "ishikari_module_version";

/// A run, with the parts of its definition its nodes need.
#[derive(Debug, sqlx::FromRow)]
pub(crate) struct RunDefinition {
    pub execution_id: Option<Uuid>,
    pub created_at: chrono::DateTime<chrono::Utc>,
    pub inputs: Value,
    /// The version of each module the run's nodes ran first, by name.
    pub module_versions: Value,
    pub input_schema: Value,
    pub nodes: Value,
    pub output_schema: Value,
}

/// How a node's execution ended.
pub(crate) struct NodeRecord<'a> {
    pub workflow_run_id: i64,
    pub node_id: &'a str,
    pub node_type: &'a str,
    pub status: NodeStatus,
    pub inputs: Option<&'a Value>,
    pub output: Option<&'a Value>,
    pub error: Option<&'a str>,
    pub skip_reason: Option<&'a str>,
    pub retry_count: i32,
    pub duration_ms: Option<i64>,
    /// The node's job and the claim it runs on, fencing the record (see
    /// [`ExecutionStorage::record_node_execution`]).
    pub claim: Option<(i64, i64)>,
}

/// Database row for workflow runs.
#[derive(Debug, sqlx::FromRow)]
pub struct WorkflowRunRow {
    pub id: i64,
    pub execution_id: Option<Uuid>,
    pub definition_id: i64,
    pub definition_name: String,
    pub definition_version: i32,
    pub workflow_id: i64,
    pub inputs: Value,
    pub status: String,
    pub outputs: Option<Value>,
    pub error: Option<String>,
    pub started_at: Option<chrono::DateTime<chrono::Utc>>,
    pub completed_at: Option<chrono::DateTime<chrono::Utc>>,
    pub created_at: chrono::DateTime<chrono::Utc>,
}

impl WorkflowRunRow {
    /// Convert to WorkflowExecution.
    pub fn to_execution(&self) -> WorkflowExecution {
        WorkflowExecution {
            id: self.execution_id.unwrap_or_else(Uuid::nil),
            definition_id: self.definition_id,
            name: self.definition_name.clone(),
            status: match self.status.as_str() {
                "completed" => ExecutionStatus::Completed,
                "failed" => ExecutionStatus::Failed,
                "cancelled" => ExecutionStatus::Cancelled,
                _ => ExecutionStatus::Running,
            },
            inputs: std::collections::HashMap::new(), // Would need to deserialize
            outputs: std::collections::HashMap::new(), // Would need to deserialize
            error: self.error.clone(),
            started_at: self.started_at.map(|t| t.timestamp()),
            completed_at: self.completed_at.map(|t| t.timestamp()),
        }
    }
}

/// Database row for node executions.
#[derive(Debug, sqlx::FromRow)]
pub struct NodeExecutionRow {
    pub id: i64,
    pub workflow_run_id: i64,
    pub node_id: String,
    pub node_type: String,
    pub status: String,
    pub inputs: Value,
    pub output: Option<Value>,
    pub error: Option<String>,
    pub skip_reason: Option<String>,
    pub retry_count: i32,
    pub started_at: Option<chrono::DateTime<chrono::Utc>>,
    pub completed_at: Option<chrono::DateTime<chrono::Utc>>,
    pub duration_ms: Option<i64>,
    pub created_at: chrono::DateTime<chrono::Utc>,
}

impl NodeExecutionRow {
    /// Convert to NodeExecution.
    pub fn to_execution(&self, execution_id: Uuid) -> NodeExecution {
        NodeExecution {
            execution_id,
            node_id: self.node_id.clone(),
            node_type: self.node_type.clone(),
            status: match self.status.as_str() {
                "running" => NodeStatus::Running,
                "completed" => NodeStatus::Completed,
                "failed" => NodeStatus::Failed,
                "skipped" => NodeStatus::Skipped,
                _ => NodeStatus::Pending,
            },
            inputs: std::collections::HashMap::new(), // Would need to deserialize
            output: self.output.clone().map(NodeData::Json),
            error: self.error.clone(),
            skip_reason: self.skip_reason.clone(),
            started_at: self.started_at.map(|t| t.timestamp()),
            completed_at: self.completed_at.map(|t| t.timestamp()),
            duration_ms: self.duration_ms,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_table_name_without_schema() {
        let pool = sqlx::PgPool::connect_lazy("postgres://invalid").unwrap();
        let storage = ExecutionStorage::new(pool);
        assert_eq!(
            storage.table_name("ishikari_workflow_runs"),
            "ishikari_workflow_runs"
        );
    }

    #[tokio::test]
    async fn test_table_name_with_schema() {
        let pool = sqlx::PgPool::connect_lazy("postgres://invalid").unwrap();
        let storage = ExecutionStorage::new(pool).schema("tenant_1");
        assert_eq!(
            storage.table_name("ishikari_workflow_runs"),
            "tenant_1.ishikari_workflow_runs"
        );
    }
}
