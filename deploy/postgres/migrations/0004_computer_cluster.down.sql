BEGIN;

LOCK TABLE computer_cluster_sandboxes, computer_sandbox_visits, computer_nodes, computer_reservations, computer_pool_policies, computer_pool_slots, computer_reset_receipts IN EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM computer_cluster_sandboxes)
       OR EXISTS (SELECT 1 FROM computer_sandbox_visits)
       OR EXISTS (SELECT 1 FROM computer_nodes)
       OR EXISTS (SELECT 1 FROM computer_reservations)
       OR EXISTS (SELECT 1 FROM computer_pool_policies)
       OR EXISTS (SELECT 1 FROM computer_pool_slots)
       OR EXISTS (SELECT 1 FROM computer_reset_receipts) THEN
        RAISE EXCEPTION 'cannot discard workspace placement, activity, reservations or reset receipts' USING ERRCODE = '55000';
    END IF;
END;
$$;

DROP TABLE computer_reset_receipts;

DROP TABLE computer_pool_slots;
DROP TABLE computer_pool_policies;
DROP TABLE computer_reservations;
DROP TABLE computer_nodes;

DROP TABLE computer_sandbox_visits;
DROP TABLE computer_cluster_sandboxes;

COMMIT;
