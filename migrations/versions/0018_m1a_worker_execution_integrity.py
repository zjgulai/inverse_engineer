"""Add exact Bundle membership and replayable typed Worker model output.

Revision ID: 0018_m1a_worker_execution
Revises: 0017_m1a_dossier_integrity
Create Date: 2026-08-13
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0018_m1a_worker_execution"
down_revision: str | None = "0017_m1a_dossier_integrity"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

UUID = postgresql.UUID(as_uuid=True)
NOW = sa.text("now()")


def _assert_test_database_for_downgrade() -> None:
    database_name = op.get_bind().execute(sa.text("SELECT current_database()"))
    if not str(database_name.scalar_one()).endswith("_test"):
        raise RuntimeError("downgrade is allowed only for a database ending with _test")


def _create_snapshot_and_binding_triggers() -> None:
    op.execute(
        """
        CREATE FUNCTION public.enforce_m1a_bundle_member_snapshot()
        RETURNS trigger
        LANGUAGE plpgsql
        SECURITY INVOKER
        SET search_path = pg_catalog, public, pg_temp
        AS $$
        BEGIN
            PERFORM 1
              FROM public.research_evidence_bundle_versions AS frozen_bundle
             WHERE frozen_bundle.tenant_key = NEW.tenant_key
               AND frozen_bundle.task_id = NEW.task_id
               AND frozen_bundle.evidence_bundle_version
                   = NEW.evidence_bundle_version
               FOR UPDATE;
            IF EXISTS (
                SELECT 1
                  FROM public.research_bundle_budget_reservations AS binding
                 WHERE binding.tenant_key = NEW.tenant_key
                   AND binding.task_id = NEW.task_id
                   AND binding.evidence_bundle_version
                       = NEW.evidence_bundle_version
            ) THEN
                RAISE EXCEPTION 'Bundle membership is frozen after budget binding'
                    USING ERRCODE = '55000';
            END IF;
            IF NOT EXISTS (
                SELECT 1
                  FROM public.research_evidence_bundle_versions AS bundle
                 WHERE bundle.tenant_key = NEW.tenant_key
                   AND bundle.task_id = NEW.task_id
                   AND bundle.evidence_bundle_version
                       = NEW.evidence_bundle_version
            ) THEN
                RETURN NEW;
            END IF;

            IF NOT EXISTS (
                SELECT 1
                  FROM public.research_evidence_bundle_versions AS bundle
                  JOIN public.acl_check_runs AS acl_run
                    ON acl_run.tenant_key = bundle.tenant_key
                   AND acl_run.acl_check_run_id = bundle.acl_snapshot_id
                   AND acl_run.status = 'succeeded'
                  JOIN public.acl_check_entries AS acl_entry
                    ON acl_entry.tenant_key = bundle.tenant_key
                   AND acl_entry.acl_check_run_id = bundle.acl_snapshot_id
                   AND acl_entry.resource_id = NEW.resource_id
                   AND acl_entry.allowed IS TRUE
                  JOIN public.chunks AS chunk
                    ON chunk.tenant_key = bundle.tenant_key
                   AND chunk.chunk_id = NEW.chunk_id
                  JOIN public.source_revisions AS revision
                    ON revision.tenant_key = chunk.tenant_key
                   AND revision.source_revision_id = chunk.source_revision_id
                  JOIN public.sources AS source
                    ON source.tenant_key = revision.tenant_key
                   AND source.source_id = revision.source_id
                  JOIN public.source_sync_state AS sync
                    ON sync.tenant_key = source.tenant_key
                   AND sync.source_id = source.source_id
                 WHERE bundle.tenant_key = NEW.tenant_key
                   AND bundle.task_id = NEW.task_id
                   AND bundle.evidence_bundle_version
                       = NEW.evidence_bundle_version
                   AND NEW.resource_id IS NOT NULL
                   AND chunk.source_revision_id = NEW.source_revision_id
                   AND revision.source_id = NEW.source_id
                   AND COALESCE(source.root_source_id, source.source_id)
                       = NEW.root_source_id
                   AND source.resource_id IS NOT DISTINCT FROM NEW.resource_id
                   AND source.source_locator = NEW.source_locator
                   AND chunk.content_hash = NEW.content_hash
                   AND chunk.locator_hash = NEW.locator_hash
                   AND revision.event_time IS NOT DISTINCT FROM NEW.event_time
                   AND revision.captured_at = NEW.captured_at
                   AND source.status = 'active'
                   AND revision.status = 'active'
                   AND chunk.status = 'active'
                   AND sync.sync_status = 'succeeded'
                   AND sync.current_source_revision_id = NEW.source_revision_id
            ) THEN
                RAISE EXCEPTION 'bundle member does not match current exact material'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END;
        $$
        """
    )
    op.execute(
        "REVOKE ALL PRIVILEGES ON FUNCTION "
        "public.enforce_m1a_bundle_member_snapshot() FROM PUBLIC, gtm_agent_app"
    )
    op.execute(
        "CREATE TRIGGER research_evidence_bundle_members_exact_snapshot "
        "BEFORE INSERT ON public.research_evidence_bundle_members FOR EACH ROW "
        "EXECUTE FUNCTION public.enforce_m1a_bundle_member_snapshot()"
    )
    op.execute(
        """
        CREATE FUNCTION public.enforce_worker_model_output_binding()
        RETURNS trigger
        LANGUAGE plpgsql
        SECURITY INVOKER
        SET search_path = pg_catalog, public, pg_temp
        AS $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1
                  FROM public.model_runs AS model_run
                 WHERE model_run.tenant_key = NEW.tenant_key
                   AND model_run.task_id = NEW.task_id
                   AND model_run.model_run_id = NEW.model_run_id
                   AND model_run.request_id = NEW.request_id
                   AND model_run.status = 'succeeded'
                   AND model_run.input_hash = NEW.input_hash
                   AND model_run.output_hash = NEW.output_hash
                   AND model_run.prompt_template_version = NEW.prompt_template_version
                   AND model_run.structured_output_valid IS TRUE
            ) THEN
                RAISE EXCEPTION 'typed model output does not match terminal ModelRun'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END;
        $$
        """
    )
    op.execute(
        "REVOKE ALL PRIVILEGES ON FUNCTION "
        "public.enforce_worker_model_output_binding() FROM PUBLIC, gtm_agent_app"
    )
    op.execute(
        "CREATE CONSTRAINT TRIGGER worker_model_outputs_exact_binding "
        "AFTER INSERT ON public.worker_model_outputs DEFERRABLE INITIALLY DEFERRED "
        "FOR EACH ROW EXECUTE FUNCTION public.enforce_worker_model_output_binding()"
    )


def _create_execution_spec_and_red_team_triggers() -> None:
    op.execute(
        """
        CREATE FUNCTION public.enforce_worker_model_policy_binding()
        RETURNS trigger
        LANGUAGE plpgsql
        SECURITY INVOKER
        SET search_path = pg_catalog, public, pg_temp
        AS $$
        DECLARE
            payload jsonb;
            computed_hash text;
        BEGIN
            payload := NEW.policy_payload_json::jsonb;
            computed_hash := encode(
                sha256(
                    convert_to('m1a-worker-model-policy-v1', 'UTF8')
                    || decode('00', 'hex')
                    || convert_to(NEW.policy_payload_json, 'UTF8')
                ),
                'hex'
            );
            IF computed_hash IS DISTINCT FROM NEW.policy_hash
               OR payload->>'schema_version' IS DISTINCT FROM NEW.schema_version
               OR payload->>'policy_id' IS DISTINCT FROM NEW.policy_id::text
               OR payload->>'work_kind' IS DISTINCT FROM NEW.work_kind
               OR (payload->>'max_input_tokens')::integer
                    IS DISTINCT FROM NEW.max_input_tokens
               OR (payload->>'max_output_tokens')::integer
                    IS DISTINCT FROM NEW.max_output_tokens
               OR (payload->>'single_call_cost_cap_usd')::numeric
                    IS DISTINCT FROM NEW.single_call_cost_cap_usd
               OR (payload->>'wall_time_cap_seconds')::integer
                    IS DISTINCT FROM NEW.wall_time_cap_seconds THEN
                RAISE EXCEPTION 'worker model policy is not canonical'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END;
        $$
        """
    )
    op.execute(
        "REVOKE ALL PRIVILEGES ON FUNCTION "
        "public.enforce_worker_model_policy_binding() FROM PUBLIC, gtm_agent_app"
    )
    op.execute(
        "CREATE TRIGGER research_worker_model_policies_exact_binding "
        "BEFORE INSERT ON public.research_worker_model_policies FOR EACH ROW "
        "EXECUTE FUNCTION public.enforce_worker_model_policy_binding()"
    )
    op.execute(
        """
        CREATE FUNCTION public.enforce_worker_execution_spec_binding()
        RETURNS trigger
        LANGUAGE plpgsql
        SECURITY INVOKER
        SET search_path = pg_catalog, public, pg_temp
        AS $$
        DECLARE
            work_kind text;
            work_state text;
            work_payload_hash text;
            payload jsonb;
            computed_hash text;
            policy_work_kind text;
            policy_hash text;
            policy_input_tokens integer;
            policy_output_tokens integer;
            policy_cost numeric;
            policy_wall_seconds integer;
        BEGIN
            payload := NEW.spec_payload_json::jsonb;
            computed_hash := encode(
                sha256(
                    convert_to('m1a-worker-execution-spec-v1', 'UTF8')
                    || decode('00', 'hex')
                    || convert_to(NEW.spec_payload_json, 'UTF8')
                ),
                'hex'
            );
            SELECT item.work_kind, item.state, item.payload_hash
              INTO work_kind, work_state, work_payload_hash
              FROM public.research_work_items AS item
             WHERE item.tenant_key = NEW.tenant_key
               AND item.task_id = NEW.task_id
               AND item.work_item_id = NEW.work_item_id;

            SELECT policy.work_kind, policy.policy_hash,
                   policy.max_input_tokens, policy.max_output_tokens,
                   policy.single_call_cost_cap_usd, policy.wall_time_cap_seconds
              INTO policy_work_kind, policy_hash,
                   policy_input_tokens, policy_output_tokens,
                   policy_cost, policy_wall_seconds
              FROM public.research_worker_model_policies AS policy
             WHERE policy.tenant_key = NEW.tenant_key
               AND policy.policy_id = NEW.worker_model_policy_id;

            IF ARRAY(
                   SELECT source_id::uuid
                     FROM jsonb_array_elements_text(
                         payload #> '{worker_input,allowed_source_ids}'
                     ) AS source(source_id)
                    ORDER BY source_id
               ) IS DISTINCT FROM ARRAY(
                   SELECT DISTINCT member.source_id
                     FROM public.research_evidence_bundle_members AS member
                    WHERE member.tenant_key = NEW.tenant_key
                      AND member.task_id = NEW.task_id
                      AND member.evidence_bundle_version
                          = NEW.evidence_bundle_version
                    ORDER BY member.source_id
               ) THEN
                RAISE EXCEPTION
                    'execution spec does not match frozen Bundle source set'
                    USING ERRCODE = '55000';
            END IF;

            IF work_kind IS DISTINCT FROM NEW.work_kind
               OR work_state IS DISTINCT FROM 'pending'
               OR work_payload_hash IS DISTINCT FROM NEW.spec_hash
               OR computed_hash IS DISTINCT FROM NEW.spec_hash
               OR payload->>'schema_version' IS DISTINCT FROM NEW.schema_version
               OR payload->>'task_id' IS DISTINCT FROM NEW.task_id::text
               OR payload->>'work_item_id' IS DISTINCT FROM NEW.work_item_id::text
               OR payload->>'work_kind' IS DISTINCT FROM NEW.work_kind
               OR payload->>'approved_subquestion_id'
                    IS DISTINCT FROM NEW.approved_subquestion_id::text
               OR payload->>'worker_model_policy_id'
                    IS DISTINCT FROM NEW.worker_model_policy_id::text
               OR payload->>'worker_model_policy_hash'
                    IS DISTINCT FROM NEW.worker_model_policy_hash
               OR policy_work_kind IS DISTINCT FROM NEW.work_kind
               OR policy_hash IS DISTINCT FROM NEW.worker_model_policy_hash
               OR (payload#>>'{worker_input,model_budget,max_input_tokens}')::integer
                    > policy_input_tokens
               OR (payload#>>'{worker_input,model_budget,max_output_tokens}')::integer
                    > policy_output_tokens
               OR (payload#>>'{worker_input,model_budget,max_cost_usd}')::numeric
                    > policy_cost
               OR (payload#>>'{worker_input,model_budget,max_wall_seconds}')::integer
                    > policy_wall_seconds
               OR payload#>>'{worker_input,task_id}'
                    IS DISTINCT FROM NEW.task_id::text
               OR payload#>>'{worker_input,subquestion_id}'
                    IS DISTINCT FROM NEW.approved_subquestion_id::text
               OR payload#>>'{context_seed,evidence_bundle_version}'
                    IS DISTINCT FROM NEW.evidence_bundle_version::text THEN
                RAISE EXCEPTION 'execution spec does not match exact WorkItem input'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END;
        $$
        """
    )
    op.execute(
        "REVOKE ALL PRIVILEGES ON FUNCTION "
        "public.enforce_worker_execution_spec_binding() FROM PUBLIC, gtm_agent_app"
    )
    op.execute(
        "CREATE TRIGGER research_worker_execution_specs_exact_binding "
        "BEFORE INSERT ON public.research_worker_execution_specs FOR EACH ROW "
        "EXECUTE FUNCTION public.enforce_worker_execution_spec_binding()"
    )
    op.execute(
        """
        CREATE FUNCTION public.enforce_worker_model_execution_spec_binding()
        RETURNS trigger
        LANGUAGE plpgsql
        SECURITY INVOKER
        SET search_path = pg_catalog, public, pg_temp
        AS $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1
                  FROM public.research_worker_runs AS worker
                  JOIN public.research_worker_execution_specs AS spec
                    ON spec.tenant_key = worker.tenant_key
                   AND spec.task_id = worker.task_id
                   AND spec.work_item_id = worker.work_item_id
                 WHERE worker.tenant_key = NEW.tenant_key
                   AND worker.task_id = NEW.task_id
                   AND worker.worker_run_id = NEW.origin_worker_run_id
                   AND worker.work_item_id = NEW.work_item_id
                   AND worker.input_hash = spec.spec_hash
                   AND spec.spec_hash = NEW.execution_spec_hash
            ) THEN
                RAISE EXCEPTION 'typed model output does not match execution spec'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END;
        $$
        """
    )
    op.execute(
        "REVOKE ALL PRIVILEGES ON FUNCTION "
        "public.enforce_worker_model_execution_spec_binding() "
        "FROM PUBLIC, gtm_agent_app"
    )
    op.execute(
        "CREATE CONSTRAINT TRIGGER worker_model_outputs_execution_spec_binding "
        "AFTER INSERT ON public.worker_model_outputs DEFERRABLE INITIALLY DEFERRED "
        "FOR EACH ROW EXECUTE FUNCTION "
        "public.enforce_worker_model_execution_spec_binding()"
    )


def _create_worker_budget_and_retry_guards() -> None:
    op.execute(
        """
        CREATE FUNCTION public.enforce_worker_budget_reservation_binding()
        RETURNS trigger
        LANGUAGE plpgsql
        SECURITY INVOKER
        SET search_path = pg_catalog, public, pg_temp
        AS $$
        DECLARE
            required_sources integer;
            already_bound boolean;
        BEGIN
            IF NEW.work_item_id IS NULL THEN
                RETURN NEW;
            END IF;
            PERFORM 1
              FROM public.research_evidence_bundle_versions AS frozen_bundle
             WHERE frozen_bundle.tenant_key = NEW.tenant_key
               AND frozen_bundle.task_id = NEW.task_id
               AND frozen_bundle.evidence_bundle_version
                   = NEW.evidence_bundle_version
               FOR UPDATE;
            SELECT count(DISTINCT member.source_id)::integer
              INTO required_sources
              FROM public.research_evidence_bundle_members AS member
             WHERE member.tenant_key = NEW.tenant_key
               AND member.task_id = NEW.task_id
               AND member.evidence_bundle_version = NEW.evidence_bundle_version;
            SELECT EXISTS (
                SELECT 1
                  FROM public.research_bundle_budget_reservations AS binding
                 WHERE binding.tenant_key = NEW.tenant_key
                   AND binding.task_id = NEW.task_id
                   AND binding.evidence_bundle_version = NEW.evidence_bundle_version
            ) INTO already_bound;
            IF required_sources <= 0 OR NOT EXISTS (
                SELECT 1
                  FROM public.research_worker_runs AS worker
                  JOIN public.research_work_items AS item
                    ON item.tenant_key = worker.tenant_key
                   AND item.task_id = worker.task_id
                   AND item.work_item_id = worker.work_item_id
                  JOIN public.research_worker_execution_specs AS spec
                    ON spec.tenant_key = worker.tenant_key
                   AND spec.task_id = worker.task_id
                   AND spec.work_item_id = worker.work_item_id
                 WHERE worker.tenant_key = NEW.tenant_key
                   AND worker.task_id = NEW.task_id
                   AND worker.worker_run_id = NEW.worker_run_id
                   AND worker.work_item_id = NEW.work_item_id
                   AND worker.attempt = NEW.attempt
                   AND worker.status = 'running'
                   AND worker.input_hash = NEW.execution_spec_hash
                   AND item.state = 'running'
                   AND item.attempt = NEW.attempt
                   AND item.lease_owner IS NOT NULL
                   AND item.lease_generation IS NOT NULL
                   AND item.lease_expires_at > statement_timestamp()
                   AND item.payload_hash = NEW.execution_spec_hash
                   AND spec.spec_hash = NEW.execution_spec_hash
                   AND spec.worker_model_policy_hash = NEW.worker_model_policy_hash
                   AND spec.evidence_bundle_version = NEW.evidence_bundle_version
                   AND (spec.spec_payload_json::jsonb
                        #>> '{worker_input,model_budget,max_cost_usd}')::numeric
                       = NEW.estimated_cost_usd
                   AND ARRAY(
                       SELECT source_id::uuid
                         FROM jsonb_array_elements_text(
                             spec.spec_payload_json::jsonb
                             #> '{worker_input,allowed_source_ids}'
                         ) AS source(source_id)
                        ORDER BY source_id
                   ) = ARRAY(
                       SELECT DISTINCT member.source_id
                         FROM public.research_evidence_bundle_members AS member
                        WHERE member.tenant_key = NEW.tenant_key
                          AND member.task_id = NEW.task_id
                          AND member.evidence_bundle_version
                              = NEW.evidence_bundle_version
                        ORDER BY member.source_id
                   )
            ) OR NEW.operation_key <> 'worker-model:' || NEW.worker_run_id::text
              OR NEW.source_slots <> (
                  CASE WHEN already_bound THEN 0 ELSE required_sources END
              )
            THEN
                RAISE EXCEPTION 'worker budget reservation binding is invalid'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END;
        $$
        """
    )
    op.execute(
        "REVOKE ALL PRIVILEGES ON FUNCTION "
        "public.enforce_worker_budget_reservation_binding() "
        "FROM PUBLIC, gtm_agent_app"
    )
    op.execute(
        "CREATE TRIGGER budget_reservations_worker_binding "
        "BEFORE INSERT ON public.budget_reservations FOR EACH ROW "
        "EXECUTE FUNCTION public.enforce_worker_budget_reservation_binding()"
    )
    op.execute(
        """
        CREATE FUNCTION public.enforce_worker_budget_reservation_update()
        RETURNS trigger
        LANGUAGE plpgsql
        SECURITY INVOKER
        SET search_path = pg_catalog, public, pg_temp
        AS $$
        BEGIN
            IF OLD.work_item_id IS NULL THEN
                IF NEW.work_item_id IS NOT NULL THEN
                    RAISE EXCEPTION
                        'Legacy budget reservation cannot become Worker authority'
                        USING ERRCODE = '55000';
                END IF;
                RETURN NEW;
            END IF;
            IF ROW(
                NEW.tenant_key, NEW.reservation_id, NEW.task_id,
                NEW.operation_key, NEW.work_item_id, NEW.worker_run_id,
                NEW.attempt, NEW.execution_spec_hash,
                NEW.worker_model_policy_hash, NEW.evidence_bundle_version,
                NEW.estimated_cost_usd, NEW.source_slots, NEW.created_at
            ) IS DISTINCT FROM ROW(
                OLD.tenant_key, OLD.reservation_id, OLD.task_id,
                OLD.operation_key, OLD.work_item_id, OLD.worker_run_id,
                OLD.attempt, OLD.execution_spec_hash,
                OLD.worker_model_policy_hash, OLD.evidence_bundle_version,
                OLD.estimated_cost_usd, OLD.source_slots, OLD.created_at
            ) THEN
                RAISE EXCEPTION 'Worker budget reservation binding is immutable'
                    USING ERRCODE = '55000';
            END IF;
            IF NEW IS NOT DISTINCT FROM OLD THEN
                RETURN NEW;
            END IF;
            IF OLD.status <> 'reserved'
               OR OLD.actual_cost_usd IS NOT NULL
               OR OLD.settled_at IS NOT NULL
               OR NEW.status <> 'settled'
               OR NEW.actual_cost_usd IS NULL
               OR NEW.settled_at IS NULL THEN
                RAISE EXCEPTION 'Worker budget reservation may settle only once'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END;
        $$
        """
    )
    op.execute(
        "REVOKE ALL PRIVILEGES ON FUNCTION "
        "public.enforce_worker_budget_reservation_update() "
        "FROM PUBLIC, gtm_agent_app"
    )
    op.execute(
        "CREATE TRIGGER budget_reservations_worker_update_guard "
        "BEFORE UPDATE ON public.budget_reservations FOR EACH ROW "
        "EXECUTE FUNCTION public.enforce_worker_budget_reservation_update()"
    )
    op.execute(
        """
        CREATE FUNCTION public.enforce_bundle_budget_reservation_binding()
        RETURNS trigger
        LANGUAGE plpgsql
        SECURITY INVOKER
        SET search_path = pg_catalog, public, pg_temp
        AS $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1
                  FROM public.budget_reservations AS reservation
                 WHERE reservation.tenant_key = NEW.tenant_key
                   AND reservation.task_id = NEW.task_id
                   AND reservation.reservation_id = NEW.reservation_id
                   AND reservation.evidence_bundle_version
                       = NEW.evidence_bundle_version
                   AND reservation.source_slots = NEW.distinct_source_count
                   AND reservation.status = 'reserved'
            ) OR NEW.distinct_source_count <> (
                SELECT count(DISTINCT member.source_id)::integer
                  FROM public.research_evidence_bundle_members AS member
                 WHERE member.tenant_key = NEW.tenant_key
                   AND member.task_id = NEW.task_id
                   AND member.evidence_bundle_version = NEW.evidence_bundle_version
            ) THEN
                RAISE EXCEPTION 'Bundle source reservation binding is invalid'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END;
        $$
        """
    )
    op.execute(
        "REVOKE ALL PRIVILEGES ON FUNCTION "
        "public.enforce_bundle_budget_reservation_binding() "
        "FROM PUBLIC, gtm_agent_app"
    )
    op.execute(
        "CREATE TRIGGER research_bundle_budget_reservations_exact_binding "
        "BEFORE INSERT ON public.research_bundle_budget_reservations FOR EACH ROW "
        "EXECUTE FUNCTION public.enforce_bundle_budget_reservation_binding()"
    )
    op.execute(
        """
        CREATE FUNCTION public.enforce_worker_model_run_budget_binding()
        RETURNS trigger
        LANGUAGE plpgsql
        SECURITY INVOKER
        SET search_path = pg_catalog, public, pg_temp
        AS $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1
                  FROM public.research_worker_runs AS worker
                  JOIN public.research_worker_execution_specs AS spec
                    ON spec.tenant_key = worker.tenant_key
                   AND spec.task_id = worker.task_id
                   AND spec.work_item_id = worker.work_item_id
                 WHERE worker.tenant_key = NEW.tenant_key
                   AND worker.task_id = NEW.task_id
                   AND worker.worker_run_id = NEW.request_id
            ) THEN
                IF NEW.work_item_id IS NOT NULL
                   OR NEW.execution_spec_hash IS NOT NULL
                   OR NEW.budget_reservation_id IS NOT NULL THEN
                    RAISE EXCEPTION
                        'Worker ModelRun request does not bind an execution WorkerRun'
                        USING ERRCODE = '55000';
                END IF;
                RETURN NEW;
            END IF;
            IF EXISTS (
                SELECT 1
                  FROM public.model_runs AS existing
                 WHERE existing.tenant_key = NEW.tenant_key
                   AND existing.task_id = NEW.task_id
                   AND existing.request_id = NEW.request_id
                   AND existing.work_item_id IS NOT DISTINCT FROM NEW.work_item_id
                   AND existing.execution_spec_hash
                       IS NOT DISTINCT FROM NEW.execution_spec_hash
                   AND existing.budget_reservation_id
                       IS NOT DISTINCT FROM NEW.budget_reservation_id
            ) THEN
                RETURN NEW;
            END IF;
            IF NOT EXISTS (
                SELECT 1
                  FROM public.research_worker_runs AS worker
                  JOIN public.research_work_items AS item
                    ON item.tenant_key = worker.tenant_key
                   AND item.task_id = worker.task_id
                   AND item.work_item_id = worker.work_item_id
                  JOIN public.research_worker_execution_specs AS spec
                    ON spec.tenant_key = worker.tenant_key
                   AND spec.task_id = worker.task_id
                   AND spec.work_item_id = worker.work_item_id
                  JOIN public.budget_reservations AS reservation
                    ON reservation.tenant_key = worker.tenant_key
                   AND reservation.task_id = worker.task_id
                   AND reservation.worker_run_id = worker.worker_run_id
                  JOIN public.research_worker_model_policies AS policy
                    ON policy.tenant_key = reservation.tenant_key
                   AND policy.policy_hash = reservation.worker_model_policy_hash
                 WHERE worker.tenant_key = NEW.tenant_key
                   AND worker.task_id = NEW.task_id
                   AND worker.worker_run_id = NEW.request_id
                   AND worker.work_item_id = NEW.work_item_id
                   AND worker.input_hash = NEW.execution_spec_hash
                   AND worker.status = 'running'
                   AND item.state = 'running'
                   AND item.attempt = worker.attempt
                   AND item.lease_owner IS NOT NULL
                   AND item.lease_generation IS NOT NULL
                   AND item.lease_expires_at > statement_timestamp()
                   AND spec.spec_hash = NEW.execution_spec_hash
                   AND reservation.reservation_id = NEW.budget_reservation_id
                   AND reservation.work_item_id = NEW.work_item_id
                   AND reservation.attempt = worker.attempt
                   AND reservation.execution_spec_hash = NEW.execution_spec_hash
                   AND reservation.worker_model_policy_hash
                       = spec.worker_model_policy_hash
                   AND reservation.evidence_bundle_version
                       = spec.evidence_bundle_version
                   AND reservation.status = 'reserved'
                   AND NEW.input_tokens <= policy.max_input_tokens
                   AND NEW.output_tokens <= policy.max_output_tokens
                   AND NEW.cost_usd <= reservation.estimated_cost_usd
                   AND NEW.input_source_ids = ARRAY(
                       SELECT source_id::uuid
                         FROM jsonb_array_elements_text(
                             spec.spec_payload_json::jsonb
                             #> '{worker_input,allowed_source_ids}'
                         ) AS source(source_id)
                        ORDER BY source_id
                   )
            ) THEN
                RAISE EXCEPTION 'Worker ModelRun has no exact budget reservation'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END;
        $$
        """
    )
    op.execute(
        "REVOKE ALL PRIVILEGES ON FUNCTION "
        "public.enforce_worker_model_run_budget_binding() "
        "FROM PUBLIC, gtm_agent_app"
    )
    op.execute(
        "CREATE TRIGGER model_runs_worker_budget_binding "
        "BEFORE INSERT ON public.model_runs FOR EACH ROW "
        "EXECUTE FUNCTION public.enforce_worker_model_run_budget_binding()"
    )
    op.execute(
        """
        CREATE FUNCTION public.enforce_worker_model_run_typed_output_required()
        RETURNS trigger
        LANGUAGE plpgsql
        SECURITY INVOKER
        SET search_path = pg_catalog, public, pg_temp
        AS $$
        BEGIN
            IF NEW.work_item_id IS NOT NULL
               AND NEW.status = 'succeeded'
               AND NOT EXISTS (
                   SELECT 1
                     FROM public.worker_model_outputs AS output
                    WHERE output.tenant_key = NEW.tenant_key
                      AND output.task_id = NEW.task_id
                      AND output.work_item_id = NEW.work_item_id
                      AND output.origin_worker_run_id = NEW.request_id
                      AND output.model_run_id = NEW.model_run_id
                      AND output.execution_spec_hash = NEW.execution_spec_hash
               ) THEN
                RAISE EXCEPTION
                    'succeeded Worker ModelRun requires atomic typed output'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END;
        $$
        """
    )
    op.execute(
        "REVOKE ALL PRIVILEGES ON FUNCTION "
        "public.enforce_worker_model_run_typed_output_required() "
        "FROM PUBLIC, gtm_agent_app"
    )
    op.execute(
        "CREATE CONSTRAINT TRIGGER model_runs_worker_typed_output_required "
        "AFTER INSERT ON public.model_runs DEFERRABLE INITIALLY DEFERRED "
        "FOR EACH ROW EXECUTE FUNCTION "
        "public.enforce_worker_model_run_typed_output_required()"
    )
    op.execute(
        """
        CREATE FUNCTION public.enforce_worker_model_output_use_binding()
        RETURNS trigger
        LANGUAGE plpgsql
        SECURITY INVOKER
        SET search_path = pg_catalog, public, pg_temp
        AS $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1
                  FROM public.worker_model_outputs AS output
                  JOIN public.research_worker_runs AS worker
                    ON worker.tenant_key = output.tenant_key
                   AND worker.task_id = output.task_id
                   AND worker.work_item_id = output.work_item_id
                  JOIN public.research_worker_execution_specs AS spec
                    ON spec.tenant_key = worker.tenant_key
                   AND spec.task_id = worker.task_id
                   AND spec.work_item_id = worker.work_item_id
                 WHERE output.tenant_key = NEW.tenant_key
                   AND output.task_id = NEW.task_id
                   AND output.typed_output_id = NEW.typed_output_id
                   AND output.work_item_id = NEW.work_item_id
                   AND output.execution_spec_hash = NEW.execution_spec_hash
                   AND worker.worker_run_id = NEW.worker_run_id
                   AND worker.status = 'running'
                   AND worker.input_hash = NEW.execution_spec_hash
                   AND EXISTS (
                       SELECT 1
                         FROM public.research_work_items AS item
                        WHERE item.tenant_key = worker.tenant_key
                          AND item.task_id = worker.task_id
                          AND item.work_item_id = worker.work_item_id
                          AND item.state = 'running'
                          AND item.attempt = worker.attempt
                          AND item.lease_owner IS NOT NULL
                          AND item.lease_generation IS NOT NULL
                          AND item.lease_expires_at > statement_timestamp()
                   )
                   AND spec.spec_hash = NEW.execution_spec_hash
            ) THEN
                RAISE EXCEPTION 'typed model output retry use binding is invalid'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END;
        $$
        """
    )
    op.execute(
        "REVOKE ALL PRIVILEGES ON FUNCTION "
        "public.enforce_worker_model_output_use_binding() "
        "FROM PUBLIC, gtm_agent_app"
    )
    op.execute(
        "CREATE TRIGGER worker_model_output_uses_exact_binding "
        "BEFORE INSERT ON public.worker_model_output_uses FOR EACH ROW "
        "EXECUTE FUNCTION public.enforce_worker_model_output_use_binding()"
    )
    op.execute(
        """
        CREATE FUNCTION public.enforce_red_team_counterreview_owner()
        RETURNS trigger
        LANGUAGE plpgsql
        SECURITY INVOKER
        SET search_path = pg_catalog, public, pg_temp
        AS $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1
                  FROM public.research_worker_runs AS worker
                  JOIN public.research_work_items AS item
                    ON item.tenant_key = worker.tenant_key
                   AND item.task_id = worker.task_id
                   AND item.work_item_id = worker.work_item_id
                 WHERE worker.tenant_key = NEW.tenant_key
                   AND worker.task_id = NEW.task_id
                   AND worker.worker_run_id = NEW.worker_run_id
                   AND item.work_kind = 'red_team'
            ) THEN
                RAISE EXCEPTION 'counterreview is restricted to red_team WorkItems'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END;
        $$
        """
    )
    op.execute(
        "REVOKE ALL PRIVILEGES ON FUNCTION "
        "public.enforce_red_team_counterreview_owner() FROM PUBLIC, gtm_agent_app"
    )
    op.execute(
        "CREATE TRIGGER counterevidence_reviews_red_team_owner "
        "BEFORE INSERT ON public.counterevidence_reviews FOR EACH ROW "
        "EXECUTE FUNCTION public.enforce_red_team_counterreview_owner()"
    )
    op.execute(
        """
        CREATE FUNCTION public.enforce_counterreview_attestation_binding()
        RETURNS trigger
        LANGUAGE plpgsql
        SECURITY INVOKER
        SET search_path = pg_catalog, public, pg_temp
        AS $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1
                  FROM public.research_worker_runs AS worker
                  JOIN public.research_work_items AS item
                    ON item.tenant_key = worker.tenant_key
                   AND item.task_id = worker.task_id
                   AND item.work_item_id = worker.work_item_id
                  JOIN public.research_worker_execution_specs AS spec
                    ON spec.tenant_key = worker.tenant_key
                   AND spec.task_id = worker.task_id
                   AND spec.work_item_id = worker.work_item_id
                 WHERE worker.tenant_key = NEW.tenant_key
                   AND worker.task_id = NEW.task_id
                   AND worker.worker_run_id = NEW.worker_run_id
                   AND item.work_kind = 'red_team'
                   AND worker.input_hash = spec.spec_hash
                   AND spec.spec_hash = NEW.execution_spec_hash
            ) THEN
                RAISE EXCEPTION 'attestation is restricted to its exact red_team spec'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END;
        $$
        """
    )
    op.execute(
        "REVOKE ALL PRIVILEGES ON FUNCTION "
        "public.enforce_counterreview_attestation_binding() "
        "FROM PUBLIC, gtm_agent_app"
    )
    op.execute(
        "CREATE TRIGGER worker_counterreview_attestations_exact_binding "
        "BEFORE INSERT ON public.worker_counterreview_attestations FOR EACH ROW "
        "EXECUTE FUNCTION public.enforce_counterreview_attestation_binding()"
    )


def _replace_manifest_completeness_with_v2() -> None:
    op.execute(
        "DROP TRIGGER worker_output_commit_manifest_required ON public.worker_output_commits"
    )
    op.execute(
        """
        CREATE FUNCTION public.reject_late_worker_output_manifest_v2()
        RETURNS trigger
        LANGUAGE plpgsql
        SECURITY INVOKER
        SET search_path = pg_catalog, public, pg_temp
        AS $$
        BEGIN
            IF EXISTS (
                SELECT 1
                  FROM public.worker_output_commits AS output_commit
                 WHERE output_commit.tenant_key = NEW.tenant_key
                   AND output_commit.task_id = NEW.task_id
                   AND output_commit.worker_run_id = NEW.worker_run_id
            ) THEN
                RAISE EXCEPTION 'v2 manifest cannot authenticate an existing commit'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END;
        $$
        """
    )
    op.execute(
        "REVOKE ALL PRIVILEGES ON FUNCTION "
        "public.reject_late_worker_output_manifest_v2() FROM PUBLIC, gtm_agent_app"
    )
    op.execute(
        "CREATE TRIGGER worker_output_commit_manifests_v2_no_late_binding "
        "BEFORE INSERT ON public.worker_output_commit_manifests_v2 FOR EACH ROW "
        "EXECUTE FUNCTION public.reject_late_worker_output_manifest_v2()"
    )
    op.execute(
        """
        CREATE FUNCTION public.enforce_worker_output_commit_manifest_v2()
        RETURNS trigger
        LANGUAGE plpgsql
        SECURITY INVOKER
        SET search_path = pg_catalog, public, pg_temp
        AS $$
        BEGIN
            IF (
                SELECT count(*)
                  FROM public.worker_output_commit_manifests_v2 AS manifest
                 WHERE manifest.tenant_key = NEW.tenant_key
                   AND manifest.task_id = NEW.task_id
                   AND manifest.worker_run_id = NEW.worker_run_id
            ) <> 1 OR EXISTS (
                SELECT 1
                  FROM public.worker_output_commit_manifests AS legacy_manifest
                 WHERE legacy_manifest.tenant_key = NEW.tenant_key
                   AND legacy_manifest.task_id = NEW.task_id
                   AND legacy_manifest.worker_run_id = NEW.worker_run_id
            ) THEN
                RAISE EXCEPTION 'new commit requires one v2 manifest and no v1 manifest'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NULL;
        END;
        $$
        """
    )
    op.execute(
        "REVOKE ALL PRIVILEGES ON FUNCTION "
        "public.enforce_worker_output_commit_manifest_v2() FROM PUBLIC, gtm_agent_app"
    )
    op.execute(
        "CREATE CONSTRAINT TRIGGER worker_output_commit_manifest_v2_required "
        "AFTER INSERT ON public.worker_output_commits DEFERRABLE INITIALLY DEFERRED "
        "FOR EACH ROW EXECUTE FUNCTION public.enforce_worker_output_commit_manifest_v2()"
    )


def _replace_worker_output_binding_for_gap_only() -> None:
    op.execute("ALTER TABLE public.worker_output_commits ALTER COLUMN model_run_id DROP NOT NULL")
    op.execute(
        """
        CREATE OR REPLACE FUNCTION public.enforce_m1a_worker_output_binding()
        RETURNS trigger
        LANGUAGE plpgsql
        SECURITY INVOKER
        SET search_path = pg_catalog, public, pg_temp
        AS $$
        DECLARE
            worker_status text;
            worker_hash text;
            model_status text;
            model_request_id uuid;
            model_hash text;
            membership jsonb;
            gap_only boolean;
        BEGIN
            SELECT worker.status, worker.output_hash
              INTO worker_status, worker_hash
              FROM public.research_worker_runs AS worker
             WHERE worker.tenant_key = NEW.tenant_key
               AND worker.task_id = NEW.task_id
               AND worker.worker_run_id = NEW.worker_run_id;

            SELECT manifest.membership_payload
              INTO membership
              FROM public.worker_output_commit_manifests_v2 AS manifest
             WHERE manifest.tenant_key = NEW.tenant_key
               AND manifest.task_id = NEW.task_id
               AND manifest.worker_run_id = NEW.worker_run_id;

            gap_only := membership IS NOT NULL
                AND jsonb_array_length(membership->'observation_ids') = 0
                AND jsonb_array_length(membership->'claim_ids') = 0
                AND jsonb_array_length(membership->'claim_evidence_ids') = 0
                AND jsonb_array_length(membership->'metric_request_ids') = 0
                AND jsonb_array_length(membership->'metric_operand_keys') = 0
                AND jsonb_array_length(membership->'gap_ids') > 0
                AND jsonb_array_length(membership->'contradiction_ids') = 0
                AND jsonb_array_length(
                    membership->'counterevidence_review_ids'
                ) = 0
                AND jsonb_array_length(
                    membership->'counterreview_attestation_ids'
                ) = 0;

            IF worker_status IS DISTINCT FROM 'succeeded'
               OR worker_hash IS DISTINCT FROM NEW.output_hash THEN
                RAISE EXCEPTION 'worker output commit is not bound to exact terminal facts'
                    USING ERRCODE = '55000';
            END IF;

            IF NEW.model_run_id IS NOT NULL THEN
                SELECT model.status, model.request_id, model.output_hash
                  INTO model_status, model_request_id, model_hash
                  FROM public.model_runs AS model
                 WHERE model.tenant_key = NEW.tenant_key
                   AND model.task_id = NEW.task_id
                   AND model.model_run_id = NEW.model_run_id;
            END IF;

            IF gap_only THEN
                IF NEW.model_run_id IS NOT NULL
                   AND (
                       model_status IS DISTINCT FROM 'failed'
                       OR model_request_id IS DISTINCT FROM NEW.worker_run_id
                       OR model_hash IS NOT NULL
                   ) THEN
                    RAISE EXCEPTION
                        'gap-only output requires no ModelRun or the exact failed ModelRun'
                        USING ERRCODE = '55000';
                END IF;
            ELSIF NEW.model_run_id IS NULL
               OR model_status IS DISTINCT FROM 'succeeded'
               OR model_request_id IS DISTINCT FROM NEW.worker_run_id
               OR model_hash IS NULL THEN
                RAISE EXCEPTION 'evidence output requires the exact succeeded ModelRun'
                    USING ERRCODE = '55000';
            END IF;

            IF NOT gap_only AND EXISTS (
                SELECT 1
                  FROM public.claims AS claim
                 WHERE claim.tenant_key = NEW.tenant_key
                   AND claim.task_id = NEW.task_id
                   AND claim.model_run_id = NEW.model_run_id
                   AND claim.claim_type = 'calculation'
                   AND 1 <> (
                        SELECT COUNT(*)
                          FROM public.metric_requests AS request
                         WHERE request.tenant_key = claim.tenant_key
                           AND request.task_id = claim.task_id
                           AND request.claim_id = claim.claim_id
                           AND request.worker_run_id = NEW.worker_run_id
                           AND request.metric_definition_id = claim.metric_definition_id
                   )
            ) THEN
                RAISE EXCEPTION
                    'calculation Claim requires exactly one linked metric request'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END;
        $$
        """
    )


def _restore_worker_output_binding() -> None:
    op.execute(
        """
        CREATE OR REPLACE FUNCTION public.enforce_m1a_worker_output_binding()
        RETURNS trigger
        LANGUAGE plpgsql
        SECURITY INVOKER
        SET search_path = pg_catalog, public, pg_temp
        AS $$
        DECLARE
            worker_status text;
            worker_hash text;
            model_status text;
            model_request_id uuid;
            model_hash text;
        BEGIN
            SELECT worker.status, worker.output_hash
              INTO worker_status, worker_hash
              FROM public.research_worker_runs AS worker
             WHERE worker.tenant_key = NEW.tenant_key
               AND worker.task_id = NEW.task_id
               AND worker.worker_run_id = NEW.worker_run_id;

            SELECT model.status, model.request_id, model.output_hash
              INTO model_status, model_request_id, model_hash
              FROM public.model_runs AS model
             WHERE model.tenant_key = NEW.tenant_key
               AND model.task_id = NEW.task_id
               AND model.model_run_id = NEW.model_run_id;

            IF worker_status <> 'succeeded'
               OR worker_hash IS DISTINCT FROM NEW.output_hash
               OR model_status <> 'succeeded'
               OR model_request_id IS DISTINCT FROM NEW.worker_run_id
               OR model_hash IS NULL THEN
                RAISE EXCEPTION 'worker output commit is not bound to exact terminal facts'
                    USING ERRCODE = '55000';
            END IF;

            IF EXISTS (
                SELECT 1
                  FROM public.claims AS claim
                 WHERE claim.tenant_key = NEW.tenant_key
                   AND claim.task_id = NEW.task_id
                   AND claim.model_run_id = NEW.model_run_id
                   AND claim.claim_type = 'calculation'
                   AND 1 <> (
                        SELECT COUNT(*)
                          FROM public.metric_requests AS request
                         WHERE request.tenant_key = claim.tenant_key
                           AND request.task_id = claim.task_id
                           AND request.claim_id = claim.claim_id
                           AND request.worker_run_id = NEW.worker_run_id
                           AND request.metric_definition_id = claim.metric_definition_id
                   )
            ) THEN
                RAISE EXCEPTION
                    'calculation Claim requires exactly one linked metric request'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END;
        $$
        """
    )
    op.execute("ALTER TABLE public.worker_output_commits ALTER COLUMN model_run_id SET NOT NULL")


def _create_append_only_and_counterreview_guards() -> None:
    for table_name in (
        "research_evidence_bundle_members",
        "worker_model_outputs",
        "worker_model_output_uses",
        "research_bundle_budget_reservations",
        "worker_output_commit_manifests_v2",
        "counterevidence_reviews",
    ):
        op.execute(
            f"CREATE TRIGGER {table_name}_append_only "
            f"BEFORE UPDATE OR DELETE ON public.{table_name} FOR EACH ROW "
            "EXECUTE FUNCTION public.reject_m1a_append_only_mutation()"
        )
    op.execute(
        "CREATE TRIGGER research_worker_model_policies_append_only "
        "BEFORE UPDATE OR DELETE ON public.research_worker_model_policies "
        "FOR EACH ROW EXECUTE FUNCTION public.reject_m1a_append_only_mutation()"
    )
    op.execute(
        "CREATE TRIGGER research_worker_execution_specs_append_only "
        "BEFORE UPDATE OR DELETE ON public.research_worker_execution_specs "
        "FOR EACH ROW EXECUTE FUNCTION public.reject_m1a_append_only_mutation()"
    )
    op.execute(
        "CREATE TRIGGER worker_counterreview_attestations_append_only "
        "BEFORE UPDATE OR DELETE ON public.worker_counterreview_attestations "
        "FOR EACH ROW EXECUTE FUNCTION public.reject_m1a_append_only_mutation()"
    )
    op.execute(
        """
        CREATE FUNCTION public.enforce_counterevidence_review_v2_insert()
        RETURNS trigger
        LANGUAGE plpgsql
        SECURITY INVOKER
        SET search_path = pg_catalog, public, pg_temp
        AS $$
        BEGIN
            IF NEW.evidence_bundle_version IS NULL
               OR NEW.schema_version <> 'counterevidence-v1'
               OR NEW.result_hash IS NULL
               OR NEW.status <> 'completed'
               OR jsonb_typeof(NEW.result_payload) <> 'object' THEN
                RAISE EXCEPTION 'new counterevidence review requires exact v2 facts'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END;
        $$
        """
    )
    op.execute(
        "REVOKE ALL PRIVILEGES ON FUNCTION "
        "public.enforce_counterevidence_review_v2_insert() FROM PUBLIC, gtm_agent_app"
    )
    op.execute(
        "CREATE TRIGGER counterevidence_reviews_v2_insert_guard "
        "BEFORE INSERT ON public.counterevidence_reviews FOR EACH ROW "
        "EXECUTE FUNCTION public.enforce_counterevidence_review_v2_insert()"
    )


def _create_worker_dependency_target_guard() -> None:
    op.execute(
        """
        CREATE FUNCTION public.enforce_worker_dependency_target_pending()
        RETURNS trigger
        LANGUAGE plpgsql
        SECURITY INVOKER
        SET search_path = pg_catalog, public, pg_temp
        AS $$
        DECLARE
            target_state text;
            target_started_at timestamptz;
            target_dispatch_ready_at timestamptz;
        BEGIN
            PERFORM 1
              FROM public.research_tasks AS task
             WHERE task.tenant_key = NEW.tenant_key
               AND task.task_id = NEW.task_id
             FOR UPDATE;

            SELECT item.state, item.started_at, item.dispatch_ready_at
              INTO target_state, target_started_at, target_dispatch_ready_at
              FROM public.research_work_items AS item
             WHERE item.tenant_key = NEW.tenant_key
               AND item.task_id = NEW.task_id
               AND item.work_item_id = NEW.work_item_id
             FOR UPDATE;

            IF target_state IS DISTINCT FROM 'pending'
               OR target_started_at IS NOT NULL
               OR target_dispatch_ready_at IS NOT NULL THEN
                RAISE EXCEPTION 'Worker dependency target is no longer pending'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END;
        $$
        """
    )
    op.execute(
        "REVOKE ALL PRIVILEGES ON FUNCTION "
        "public.enforce_worker_dependency_target_pending() "
        "FROM PUBLIC, gtm_agent_app"
    )
    op.execute(
        "CREATE TRIGGER research_work_item_dependencies_target_pending "
        "BEFORE INSERT ON public.research_work_item_dependencies FOR EACH ROW "
        "EXECUTE FUNCTION public.enforce_worker_dependency_target_pending()"
    )


def _grant_exact_permissions() -> None:
    op.execute(
        "REVOKE ALL ON TABLE public.research_worker_model_policies FROM PUBLIC, gtm_agent_app"
    )
    op.execute("GRANT SELECT ON TABLE public.research_worker_model_policies TO gtm_agent_app")
    for table_name in (
        "research_worker_execution_specs",
        "research_evidence_bundle_members",
        "worker_model_outputs",
        "worker_model_output_uses",
        "research_bundle_budget_reservations",
        "worker_output_commit_manifests_v2",
        "worker_counterreview_attestations",
        "counterevidence_reviews",
    ):
        op.execute(f"REVOKE ALL ON TABLE public.{table_name} FROM PUBLIC, gtm_agent_app")
        op.execute(f"GRANT SELECT, INSERT ON TABLE public.{table_name} TO gtm_agent_app")


def upgrade() -> None:
    op.create_table(
        "research_worker_model_policies",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("policy_id", UUID, nullable=False),
        sa.Column("schema_version", sa.String(64), nullable=False),
        sa.Column("work_kind", sa.String(128), nullable=False),
        sa.Column("max_input_tokens", sa.Integer(), nullable=False),
        sa.Column("max_output_tokens", sa.Integer(), nullable=False),
        sa.Column("single_call_cost_cap_usd", sa.Numeric(24, 12), nullable=False),
        sa.Column("wall_time_cap_seconds", sa.Integer(), nullable=False),
        sa.Column("policy_payload_json", sa.Text(), nullable=False),
        sa.Column("policy_hash", sa.String(64), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.CheckConstraint(
            "schema_version = 'm1a-worker-model-policy-v1'",
            name="research_worker_model_policy_schema_version",
        ),
        sa.CheckConstraint(
            "work_kind IN ('channel_radar', 'voc_jtbd', 'competitor_research', "
            "'content_analysis', 'opportunity_scoring', 'red_team')",
            name="research_worker_model_policy_work_kind",
        ),
        sa.CheckConstraint(
            "max_input_tokens > 0",
            name="research_worker_model_policy_input_tokens_positive",
        ),
        sa.CheckConstraint(
            "max_output_tokens > 0",
            name="research_worker_model_policy_output_tokens_positive",
        ),
        sa.CheckConstraint(
            "single_call_cost_cap_usd > 0",
            name="research_worker_model_policy_cost_positive",
        ),
        sa.CheckConstraint(
            "wall_time_cap_seconds > 0",
            name="research_worker_model_policy_wall_positive",
        ),
        sa.CheckConstraint(
            "policy_hash ~ '^[0-9a-f]{64}$'",
            name="research_worker_model_policy_hash_sha256",
        ),
        sa.CheckConstraint(
            "jsonb_typeof(policy_payload_json::jsonb) = 'object'",
            name="research_worker_model_policy_payload_object",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key"],
            ["tenants.tenant_key"],
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("tenant_key", "policy_id"),
        sa.UniqueConstraint(
            "tenant_key",
            "work_kind",
            name="uq_research_worker_model_policy_work_kind",
        ),
        sa.UniqueConstraint("tenant_key", "policy_hash"),
    )
    op.create_table(
        "research_worker_execution_specs",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("task_id", UUID, nullable=False),
        sa.Column("work_item_id", UUID, nullable=False),
        sa.Column("schema_version", sa.String(64), nullable=False),
        sa.Column("work_kind", sa.String(128), nullable=False),
        sa.Column("approved_subquestion_id", UUID, nullable=False),
        sa.Column("worker_model_policy_id", UUID, nullable=False),
        sa.Column("worker_model_policy_hash", sa.String(64), nullable=False),
        sa.Column("evidence_bundle_version", sa.Integer(), nullable=False),
        sa.Column("spec_payload_json", sa.Text(), nullable=False),
        sa.Column("spec_hash", sa.String(64), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.CheckConstraint(
            "schema_version = 'm1a-worker-execution-spec-v1'",
            name="research_worker_execution_spec_schema_version",
        ),
        sa.CheckConstraint(
            "work_kind IN ('channel_radar', 'voc_jtbd', 'competitor_research', "
            "'content_analysis', 'opportunity_scoring', 'red_team')",
            name="research_worker_execution_spec_work_kind",
        ),
        sa.CheckConstraint(
            "evidence_bundle_version > 0",
            name="research_worker_execution_spec_bundle_positive",
        ),
        sa.CheckConstraint(
            "spec_hash ~ '^[0-9a-f]{64}$'",
            name="research_worker_execution_spec_hash_sha256",
        ),
        sa.CheckConstraint(
            "worker_model_policy_hash ~ '^[0-9a-f]{64}$'",
            name="research_worker_execution_spec_policy_hash_sha256",
        ),
        sa.CheckConstraint(
            "jsonb_typeof(spec_payload_json::jsonb) = 'object'",
            name="research_worker_execution_spec_payload_object",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "worker_model_policy_id"],
            [
                "research_worker_model_policies.tenant_key",
                "research_worker_model_policies.policy_id",
            ],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id", "work_item_id"],
            [
                "research_work_items.tenant_key",
                "research_work_items.task_id",
                "research_work_items.work_item_id",
            ],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id", "evidence_bundle_version"],
            [
                "research_evidence_bundle_versions.tenant_key",
                "research_evidence_bundle_versions.task_id",
                "research_evidence_bundle_versions.evidence_bundle_version",
            ],
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("tenant_key", "task_id", "work_item_id"),
        sa.UniqueConstraint(
            "tenant_key",
            "task_id",
            "work_kind",
            "approved_subquestion_id",
            name="uq_research_worker_execution_spec_subquestion_kind",
        ),
        sa.UniqueConstraint("tenant_key", "task_id", "spec_hash"),
    )
    op.create_table(
        "research_evidence_bundle_members",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("task_id", UUID, nullable=False),
        sa.Column("evidence_bundle_version", sa.Integer(), nullable=False),
        sa.Column("chunk_id", UUID, nullable=False),
        sa.Column("source_id", UUID, nullable=False),
        sa.Column("root_source_id", UUID, nullable=False),
        sa.Column("source_revision_id", UUID, nullable=False),
        sa.Column("resource_id", UUID),
        sa.Column("source_locator", sa.String(2048), nullable=False),
        sa.Column("content_hash", sa.String(64), nullable=False),
        sa.Column("locator_hash", sa.String(64), nullable=False),
        sa.Column("event_time", sa.DateTime(timezone=True)),
        sa.Column("captured_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.CheckConstraint(
            "content_hash ~ '^[0-9a-f]{64}$' AND locator_hash ~ '^[0-9a-f]{64}$'",
            name="research_evidence_bundle_member_hashes_sha256",
        ),
        sa.CheckConstraint(
            "btrim(source_locator) <> ''",
            name="research_evidence_bundle_member_locator_nonempty",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id", "evidence_bundle_version"],
            [
                "research_evidence_bundle_versions.tenant_key",
                "research_evidence_bundle_versions.task_id",
                "research_evidence_bundle_versions.evidence_bundle_version",
            ],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "source_id", "source_revision_id"],
            [
                "source_revisions.tenant_key",
                "source_revisions.source_id",
                "source_revisions.source_revision_id",
            ],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "chunk_id", "source_revision_id"],
            ["chunks.tenant_key", "chunks.chunk_id", "chunks.source_revision_id"],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "root_source_id"],
            ["sources.tenant_key", "sources.source_id"],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "resource_id"],
            ["resources.tenant_key", "resources.resource_id"],
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("tenant_key", "task_id", "evidence_bundle_version", "chunk_id"),
    )
    for column in (
        sa.Column("work_item_id", UUID),
        sa.Column("worker_run_id", UUID),
        sa.Column("attempt", sa.Integer()),
        sa.Column("execution_spec_hash", sa.String(64)),
        sa.Column("worker_model_policy_hash", sa.String(64)),
        sa.Column("evidence_bundle_version", sa.Integer()),
    ):
        op.add_column("budget_reservations", column)
    op.create_check_constraint(
        "budget_reservation_worker_binding_all_or_none",
        "budget_reservations",
        "(work_item_id IS NULL AND worker_run_id IS NULL AND attempt IS NULL "
        "AND execution_spec_hash IS NULL AND worker_model_policy_hash IS NULL "
        "AND evidence_bundle_version IS NULL) OR "
        "(work_item_id IS NOT NULL AND worker_run_id IS NOT NULL AND attempt > 0 "
        "AND execution_spec_hash ~ '^[0-9a-f]{64}$' "
        "AND worker_model_policy_hash ~ '^[0-9a-f]{64}$' "
        "AND evidence_bundle_version > 0)",
    )
    op.create_unique_constraint(
        "uq_budget_reservation_tenant_task_reservation",
        "budget_reservations",
        ["tenant_key", "task_id", "reservation_id"],
    )
    op.create_unique_constraint(
        "uq_budget_reservation_worker_run",
        "budget_reservations",
        ["tenant_key", "task_id", "worker_run_id"],
    )
    op.create_foreign_key(
        "fk_budget_reservation_worker_work_item",
        "budget_reservations",
        "research_work_items",
        ["tenant_key", "task_id", "work_item_id"],
        ["tenant_key", "task_id", "work_item_id"],
        ondelete="RESTRICT",
    )
    op.create_foreign_key(
        "fk_budget_reservation_worker_run",
        "budget_reservations",
        "research_worker_runs",
        ["tenant_key", "task_id", "worker_run_id"],
        ["tenant_key", "task_id", "worker_run_id"],
        ondelete="RESTRICT",
    )
    op.create_foreign_key(
        "fk_budget_reservation_execution_spec",
        "budget_reservations",
        "research_worker_execution_specs",
        ["tenant_key", "task_id", "work_item_id"],
        ["tenant_key", "task_id", "work_item_id"],
        ondelete="RESTRICT",
    )
    op.create_foreign_key(
        "fk_budget_reservation_worker_policy_hash",
        "budget_reservations",
        "research_worker_model_policies",
        ["tenant_key", "worker_model_policy_hash"],
        ["tenant_key", "policy_hash"],
        ondelete="RESTRICT",
    )
    op.create_foreign_key(
        "fk_budget_reservation_evidence_bundle",
        "budget_reservations",
        "research_evidence_bundle_versions",
        ["tenant_key", "task_id", "evidence_bundle_version"],
        ["tenant_key", "task_id", "evidence_bundle_version"],
        ondelete="RESTRICT",
    )
    op.add_column("model_runs", sa.Column("work_item_id", UUID))
    op.add_column("model_runs", sa.Column("execution_spec_hash", sa.String(64)))
    op.add_column("model_runs", sa.Column("budget_reservation_id", UUID))
    op.create_check_constraint(
        "model_run_worker_budget_binding_all_or_none",
        "model_runs",
        "(work_item_id IS NULL AND execution_spec_hash IS NULL "
        "AND budget_reservation_id IS NULL) OR "
        "(work_item_id IS NOT NULL "
        "AND execution_spec_hash ~ '^[0-9a-f]{64}$' "
        "AND budget_reservation_id IS NOT NULL)",
    )
    op.create_foreign_key(
        "fk_model_run_worker_work_item",
        "model_runs",
        "research_work_items",
        ["tenant_key", "task_id", "work_item_id"],
        ["tenant_key", "task_id", "work_item_id"],
        ondelete="RESTRICT",
    )
    op.create_foreign_key(
        "fk_model_run_budget_reservation",
        "model_runs",
        "budget_reservations",
        ["tenant_key", "task_id", "budget_reservation_id"],
        ["tenant_key", "task_id", "reservation_id"],
        ondelete="RESTRICT",
    )
    op.create_table(
        "worker_model_outputs",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("task_id", UUID, nullable=False),
        sa.Column(
            "typed_output_id",
            UUID,
            server_default=sa.text("gen_random_uuid()"),
            nullable=False,
        ),
        sa.Column("work_item_id", UUID, nullable=False),
        sa.Column("origin_worker_run_id", UUID, nullable=False),
        sa.Column("model_run_id", UUID, nullable=False),
        sa.Column("request_id", UUID, nullable=False),
        sa.Column("input_hash", sa.String(64), nullable=False),
        sa.Column("prompt_hash", sa.String(64), nullable=False),
        sa.Column("execution_spec_hash", sa.String(64), nullable=False),
        sa.Column("prompt_template_version", sa.String(128), nullable=False),
        sa.Column("output_schema_name", sa.String(255), nullable=False),
        sa.Column("output_schema_version", sa.String(128), nullable=False),
        sa.Column("output_payload", postgresql.JSONB(), nullable=False),
        sa.Column("output_hash", sa.String(64), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.CheckConstraint(
            "input_hash ~ '^[0-9a-f]{64}$'",
            name="worker_model_output_input_hash_sha256",
        ),
        sa.CheckConstraint(
            "prompt_hash ~ '^[0-9a-f]{64}$'",
            name="worker_model_output_prompt_hash_sha256",
        ),
        sa.CheckConstraint(
            "execution_spec_hash ~ '^[0-9a-f]{64}$'",
            name="worker_model_output_execution_spec_hash_sha256",
        ),
        sa.CheckConstraint(
            "output_hash ~ '^[0-9a-f]{64}$'",
            name="worker_model_output_hash_sha256",
        ),
        sa.CheckConstraint(
            "jsonb_typeof(output_payload) = 'object'",
            name="worker_model_output_payload_object",
        ),
        sa.CheckConstraint(
            "request_id = origin_worker_run_id",
            name="worker_model_output_request_is_origin_worker_run",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id", "work_item_id"],
            [
                "research_work_items.tenant_key",
                "research_work_items.task_id",
                "research_work_items.work_item_id",
            ],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id", "origin_worker_run_id"],
            [
                "research_worker_runs.tenant_key",
                "research_worker_runs.task_id",
                "research_worker_runs.worker_run_id",
            ],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id", "model_run_id"],
            ["model_runs.tenant_key", "model_runs.task_id", "model_runs.model_run_id"],
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("tenant_key", "task_id", "typed_output_id"),
        sa.UniqueConstraint(
            "tenant_key",
            "task_id",
            "work_item_id",
            "execution_spec_hash",
            name="worker_model_outputs_retry_stable_identity",
        ),
        sa.UniqueConstraint("tenant_key", "task_id", "origin_worker_run_id"),
        sa.UniqueConstraint("tenant_key", "task_id", "model_run_id"),
        sa.UniqueConstraint("tenant_key", "request_id"),
    )
    op.create_table(
        "worker_model_output_uses",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("task_id", UUID, nullable=False),
        sa.Column("worker_run_id", UUID, nullable=False),
        sa.Column("typed_output_id", UUID, nullable=False),
        sa.Column("work_item_id", UUID, nullable=False),
        sa.Column("execution_spec_hash", sa.String(64), nullable=False),
        sa.Column("used_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.CheckConstraint(
            "execution_spec_hash ~ '^[0-9a-f]{64}$'",
            name="worker_model_output_use_spec_hash_sha256",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id", "worker_run_id"],
            [
                "research_worker_runs.tenant_key",
                "research_worker_runs.task_id",
                "research_worker_runs.worker_run_id",
            ],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id", "typed_output_id"],
            [
                "worker_model_outputs.tenant_key",
                "worker_model_outputs.task_id",
                "worker_model_outputs.typed_output_id",
            ],
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("tenant_key", "task_id", "worker_run_id"),
    )
    op.create_table(
        "research_bundle_budget_reservations",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("task_id", UUID, nullable=False),
        sa.Column("evidence_bundle_version", sa.Integer(), nullable=False),
        sa.Column("reservation_id", UUID, nullable=False),
        sa.Column("distinct_source_count", sa.Integer(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.CheckConstraint(
            "evidence_bundle_version > 0 AND distinct_source_count > 0",
            name="research_bundle_budget_reservation_positive",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id", "evidence_bundle_version"],
            [
                "research_evidence_bundle_versions.tenant_key",
                "research_evidence_bundle_versions.task_id",
                "research_evidence_bundle_versions.evidence_bundle_version",
            ],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id", "reservation_id"],
            [
                "budget_reservations.tenant_key",
                "budget_reservations.task_id",
                "budget_reservations.reservation_id",
            ],
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("tenant_key", "task_id", "evidence_bundle_version"),
        sa.UniqueConstraint("tenant_key", "task_id", "reservation_id"),
    )
    membership_keys = (
        "observation_ids",
        "claim_ids",
        "claim_evidence_ids",
        "metric_request_ids",
        "metric_operand_keys",
        "gap_ids",
        "contradiction_ids",
        "counterevidence_review_ids",
        "counterreview_attestation_ids",
    )
    membership_key_array = "ARRAY[" + ", ".join(f"'{key}'" for key in membership_keys) + "]"
    membership_array_checks = " AND ".join(
        f"jsonb_typeof(membership_payload->'{key}') = 'array'" for key in membership_keys
    )
    op.create_table(
        "worker_output_commit_manifests_v2",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("task_id", UUID, nullable=False),
        sa.Column("worker_run_id", UUID, nullable=False),
        sa.Column("schema_version", sa.String(64), nullable=False),
        sa.Column("membership_payload", postgresql.JSONB(), nullable=False),
        sa.Column("manifest_hash", sa.String(64), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.CheckConstraint(
            "schema_version = 'worker-output-membership-v2'",
            name="worker_output_manifest_v2_schema_version",
        ),
        sa.CheckConstraint(
            "jsonb_typeof(membership_payload) = 'object' "
            f"AND membership_payload ?& {membership_key_array} "
            f"AND membership_payload - {membership_key_array} = '{{}}'::jsonb "
            f"AND {membership_array_checks}",
            name="worker_output_manifest_v2_payload_shape",
        ),
        sa.CheckConstraint(
            "manifest_hash ~ '^[0-9a-f]{64}$'",
            name="worker_output_manifest_v2_hash_sha256",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id", "worker_run_id"],
            [
                "worker_output_commits.tenant_key",
                "worker_output_commits.task_id",
                "worker_output_commits.worker_run_id",
            ],
            ondelete="RESTRICT",
            deferrable=True,
            initially="DEFERRED",
        ),
        sa.PrimaryKeyConstraint("tenant_key", "task_id", "worker_run_id"),
    )
    op.create_table(
        "worker_counterreview_attestations",
        sa.Column("tenant_key", sa.String(128), nullable=False),
        sa.Column("task_id", UUID, nullable=False),
        sa.Column("attestation_id", UUID, nullable=False),
        sa.Column("worker_run_id", UUID, nullable=False),
        sa.Column("execution_spec_hash", sa.String(64), nullable=False),
        sa.Column("schema_version", sa.String(64), nullable=False),
        sa.Column("result_payload", postgresql.JSONB(), nullable=False),
        sa.Column("result_hash", sa.String(64), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=NOW, nullable=False),
        sa.CheckConstraint(
            "schema_version = 'counterreview-attestation-v1'",
            name="worker_counterreview_attestation_schema_version",
        ),
        sa.CheckConstraint(
            "execution_spec_hash ~ '^[0-9a-f]{64}$' AND result_hash ~ '^[0-9a-f]{64}$'",
            name="worker_counterreview_attestation_hashes_sha256",
        ),
        sa.CheckConstraint(
            "jsonb_typeof(result_payload) = 'object'",
            name="worker_counterreview_attestation_payload_object",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_key", "task_id", "worker_run_id"],
            [
                "research_worker_runs.tenant_key",
                "research_worker_runs.task_id",
                "research_worker_runs.worker_run_id",
            ],
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("tenant_key", "task_id", "attestation_id"),
        sa.UniqueConstraint("tenant_key", "task_id", "worker_run_id"),
    )
    op.add_column(
        "counterevidence_reviews",
        sa.Column("evidence_bundle_version", sa.Integer()),
    )
    op.add_column(
        "counterevidence_reviews",
        sa.Column("schema_version", sa.String(64)),
    )
    op.add_column(
        "counterevidence_reviews",
        sa.Column("result_hash", sa.String(64)),
    )
    op.create_foreign_key(
        "fk_counterevidence_review_exact_bundle",
        "counterevidence_reviews",
        "research_evidence_bundle_versions",
        ["tenant_key", "task_id", "evidence_bundle_version"],
        ["tenant_key", "task_id", "evidence_bundle_version"],
        ondelete="RESTRICT",
    )
    op.create_check_constraint(
        "counterevidence_review_v2_integrity",
        "counterevidence_reviews",
        "(schema_version IS NULL AND evidence_bundle_version IS NULL "
        "AND result_hash IS NULL) OR "
        "(schema_version = 'counterevidence-v1' "
        "AND evidence_bundle_version IS NOT NULL "
        "AND evidence_bundle_version > 0 "
        "AND result_hash ~ '^[0-9a-f]{64}$' "
        "AND status = 'completed' "
        "AND jsonb_typeof(result_payload) = 'object')",
    )
    _replace_worker_output_binding_for_gap_only()
    _create_snapshot_and_binding_triggers()
    _create_execution_spec_and_red_team_triggers()
    _create_worker_budget_and_retry_guards()
    _replace_manifest_completeness_with_v2()
    _create_append_only_and_counterreview_guards()
    _create_worker_dependency_target_guard()
    _grant_exact_permissions()


def downgrade() -> None:
    _assert_test_database_for_downgrade()
    bind = op.get_bind()
    facts = bind.execute(
        sa.text(
            "SELECT "
            "(SELECT count(*) FROM public.research_worker_model_policies) + "
            "(SELECT count(*) FROM public.research_evidence_bundle_members) + "
            "(SELECT count(*) FROM public.research_worker_execution_specs) + "
            "(SELECT count(*) FROM public.worker_model_outputs) + "
            "(SELECT count(*) FROM public.worker_model_output_uses) + "
            "(SELECT count(*) FROM public.research_bundle_budget_reservations) + "
            "(SELECT count(*) FROM public.budget_reservations "
            "WHERE work_item_id IS NOT NULL) + "
            "(SELECT count(*) FROM public.model_runs "
            "WHERE budget_reservation_id IS NOT NULL) + "
            "(SELECT count(*) FROM public.worker_output_commit_manifests_v2) + "
            "(SELECT count(*) FROM public.worker_counterreview_attestations) + "
            "(SELECT count(*) FROM public.counterevidence_reviews "
            "WHERE evidence_bundle_version IS NOT NULL "
            "OR schema_version IS NOT NULL OR result_hash IS NOT NULL)"
        )
    ).scalar_one()
    if int(facts) != 0:
        raise RuntimeError("0018 facts are nonempty; forward fix is required")
    op.execute(
        "DROP TRIGGER research_work_item_dependencies_target_pending "
        "ON public.research_work_item_dependencies"
    )
    op.execute(
        "DROP TRIGGER worker_model_output_uses_exact_binding ON public.worker_model_output_uses"
    )
    op.execute("DROP TRIGGER model_runs_worker_typed_output_required ON public.model_runs")
    op.execute("DROP TRIGGER model_runs_worker_budget_binding ON public.model_runs")
    op.execute(
        "DROP TRIGGER research_bundle_budget_reservations_exact_binding "
        "ON public.research_bundle_budget_reservations"
    )
    op.execute("DROP TRIGGER budget_reservations_worker_update_guard ON public.budget_reservations")
    op.execute("DROP TRIGGER budget_reservations_worker_binding ON public.budget_reservations")
    op.execute(
        "DROP TRIGGER research_worker_model_policies_exact_binding "
        "ON public.research_worker_model_policies"
    )
    op.execute(
        "DROP TRIGGER worker_output_commit_manifest_v2_required ON public.worker_output_commits"
    )
    op.execute(
        "DROP TRIGGER worker_output_commit_manifests_v2_no_late_binding "
        "ON public.worker_output_commit_manifests_v2"
    )
    op.execute(
        "DROP TRIGGER counterevidence_reviews_v2_insert_guard ON public.counterevidence_reviews"
    )
    op.execute(
        "DROP TRIGGER counterevidence_reviews_red_team_owner ON public.counterevidence_reviews"
    )
    op.execute(
        "DROP TRIGGER worker_counterreview_attestations_exact_binding "
        "ON public.worker_counterreview_attestations"
    )
    op.execute(
        "DROP TRIGGER worker_model_outputs_execution_spec_binding ON public.worker_model_outputs"
    )
    op.execute(
        "DROP TRIGGER research_worker_execution_specs_exact_binding "
        "ON public.research_worker_execution_specs"
    )
    op.execute("DROP TRIGGER worker_model_outputs_exact_binding ON public.worker_model_outputs")
    op.execute(
        "DROP TRIGGER research_evidence_bundle_members_exact_snapshot "
        "ON public.research_evidence_bundle_members"
    )
    for table_name in (
        "research_worker_execution_specs",
        "research_evidence_bundle_members",
        "worker_model_outputs",
        "worker_model_output_uses",
        "research_bundle_budget_reservations",
        "worker_output_commit_manifests_v2",
        "worker_counterreview_attestations",
        "counterevidence_reviews",
    ):
        op.execute(f"DROP TRIGGER {table_name}_append_only ON public.{table_name}")
    op.execute(
        "DROP TRIGGER research_worker_model_policies_append_only "
        "ON public.research_worker_model_policies"
    )
    op.execute("DROP FUNCTION public.enforce_counterevidence_review_v2_insert()")
    op.execute("DROP FUNCTION public.enforce_worker_dependency_target_pending()")
    op.execute("DROP FUNCTION public.enforce_worker_model_output_use_binding()")
    op.execute("DROP FUNCTION public.enforce_worker_model_run_typed_output_required()")
    op.execute("DROP FUNCTION public.enforce_worker_model_run_budget_binding()")
    op.execute("DROP FUNCTION public.enforce_bundle_budget_reservation_binding()")
    op.execute("DROP FUNCTION public.enforce_worker_budget_reservation_update()")
    op.execute("DROP FUNCTION public.enforce_worker_budget_reservation_binding()")
    op.execute("DROP FUNCTION public.enforce_counterreview_attestation_binding()")
    op.execute("DROP FUNCTION public.enforce_red_team_counterreview_owner()")
    op.execute("DROP FUNCTION public.enforce_worker_model_execution_spec_binding()")
    op.execute("DROP FUNCTION public.enforce_worker_execution_spec_binding()")
    op.execute("DROP FUNCTION public.enforce_worker_model_policy_binding()")
    op.execute("DROP FUNCTION public.enforce_worker_output_commit_manifest_v2()")
    op.execute("DROP FUNCTION public.reject_late_worker_output_manifest_v2()")
    op.execute("DROP FUNCTION public.enforce_worker_model_output_binding()")
    op.execute("DROP FUNCTION public.enforce_m1a_bundle_member_snapshot()")
    op.execute(
        "CREATE CONSTRAINT TRIGGER worker_output_commit_manifest_required "
        "AFTER INSERT ON public.worker_output_commits DEFERRABLE INITIALLY DEFERRED "
        "FOR EACH ROW EXECUTE FUNCTION public.enforce_worker_output_commit_manifest()"
    )
    op.execute("REVOKE ALL ON TABLE public.counterevidence_reviews FROM gtm_agent_app")
    op.execute(
        "GRANT SELECT, INSERT, UPDATE ON TABLE public.counterevidence_reviews TO gtm_agent_app"
    )
    op.drop_constraint(
        "counterevidence_review_v2_integrity",
        "counterevidence_reviews",
        type_="check",
    )
    op.drop_constraint(
        "fk_counterevidence_review_exact_bundle",
        "counterevidence_reviews",
        type_="foreignkey",
    )
    op.drop_column("counterevidence_reviews", "result_hash")
    op.drop_column("counterevidence_reviews", "schema_version")
    op.drop_column("counterevidence_reviews", "evidence_bundle_version")
    op.drop_table("worker_counterreview_attestations")
    op.drop_table("worker_output_commit_manifests_v2")
    op.drop_table("worker_model_output_uses")
    op.drop_table("worker_model_outputs")
    op.drop_table("research_bundle_budget_reservations")
    op.drop_constraint("fk_model_run_budget_reservation", "model_runs", type_="foreignkey")
    op.drop_constraint("fk_model_run_worker_work_item", "model_runs", type_="foreignkey")
    op.drop_constraint(
        "model_run_worker_budget_binding_all_or_none",
        "model_runs",
        type_="check",
    )
    op.drop_column("model_runs", "budget_reservation_id")
    op.drop_column("model_runs", "execution_spec_hash")
    op.drop_column("model_runs", "work_item_id")
    op.drop_constraint(
        "fk_budget_reservation_evidence_bundle",
        "budget_reservations",
        type_="foreignkey",
    )
    op.drop_constraint(
        "fk_budget_reservation_worker_policy_hash",
        "budget_reservations",
        type_="foreignkey",
    )
    op.drop_constraint(
        "fk_budget_reservation_execution_spec",
        "budget_reservations",
        type_="foreignkey",
    )
    op.drop_constraint(
        "fk_budget_reservation_worker_run",
        "budget_reservations",
        type_="foreignkey",
    )
    op.drop_constraint(
        "fk_budget_reservation_worker_work_item",
        "budget_reservations",
        type_="foreignkey",
    )
    op.drop_constraint(
        "uq_budget_reservation_worker_run",
        "budget_reservations",
        type_="unique",
    )
    op.drop_constraint(
        "uq_budget_reservation_tenant_task_reservation",
        "budget_reservations",
        type_="unique",
    )
    op.drop_constraint(
        "budget_reservation_worker_binding_all_or_none",
        "budget_reservations",
        type_="check",
    )
    for column_name in (
        "evidence_bundle_version",
        "worker_model_policy_hash",
        "execution_spec_hash",
        "attempt",
        "worker_run_id",
        "work_item_id",
    ):
        op.drop_column("budget_reservations", column_name)
    op.drop_table("research_evidence_bundle_members")
    op.drop_table("research_worker_execution_specs")
    op.drop_table("research_worker_model_policies")
    _restore_worker_output_binding()
