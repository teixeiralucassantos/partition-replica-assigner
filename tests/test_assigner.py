import pytest

from replica_assigner.assigner import ReplicaAssigner, Broker, InsufficientBrokersError


def make_brokers():
    return [
        Broker("broker-1", rack="rack-a"),
        Broker("broker-2", rack="rack-a"),
        Broker("broker-3", rack="rack-b"),
        Broker("broker-4", rack="rack-b"),
    ]


def test_assign_raises_when_replication_factor_exceeds_broker_count():
    assigner = ReplicaAssigner(make_brokers())
    with pytest.raises(InsufficientBrokersError):
        assigner.assign(num_partitions=1, replication_factor=10)


def test_empty_broker_list_raises():
    with pytest.raises(InsufficientBrokersError):
        ReplicaAssigner([])


def test_each_partition_has_requested_number_of_replicas():
    assigner = ReplicaAssigner(make_brokers())
    assignment = assigner.assign(num_partitions=6, replication_factor=3)
    for replicas in assignment.values():
        assert len(replicas) == 3


def test_replicas_of_same_partition_are_distinct_brokers():
    assigner = ReplicaAssigner(make_brokers())
    assignment = assigner.assign(num_partitions=6, replication_factor=3)
    for replicas in assignment.values():
        assert len(set(replicas)) == len(replicas)


def test_replicas_prefer_different_racks_when_possible():
    assigner = ReplicaAssigner(make_brokers())
    assignment = assigner.assign(num_partitions=4, replication_factor=2)

    broker_to_rack = {b.broker_id: b.rack for b in make_brokers()}
    for replicas in assignment.values():
        racks = {broker_to_rack[r] for r in replicas}
        assert len(racks) == 2  # os dois brokers escolhidos sao de racks diferentes


def test_leaders_are_rotated_across_partitions():
    assigner = ReplicaAssigner(make_brokers())
    assignment = assigner.assign(num_partitions=4, replication_factor=2)
    leaders = [replicas[0] for replicas in assignment.values()]
    assert len(set(leaders)) > 1


def test_leader_distribution_is_balanced():
    assigner = ReplicaAssigner(make_brokers())
    assignment = assigner.assign(num_partitions=8, replication_factor=2)
    distribution = assigner.leader_distribution(assignment)
    assert max(distribution.values()) - min(distribution.values()) <= 1


def test_rebalance_removes_broker_from_all_partitions():
    assigner = ReplicaAssigner(make_brokers())
    assignment = assigner.assign(num_partitions=6, replication_factor=3)

    new_assignment = assigner.rebalance_after_broker_removal(assignment, "broker-1")
    for replicas in new_assignment.values():
        assert "broker-1" not in replicas


def test_rebalance_preserves_replication_factor():
    assigner = ReplicaAssigner(make_brokers())
    assignment = assigner.assign(num_partitions=6, replication_factor=3)

    new_assignment = assigner.rebalance_after_broker_removal(assignment, "broker-2")
    for replicas in new_assignment.values():
        assert len(replicas) == 3
        assert len(set(replicas)) == 3


def test_rebalance_with_no_brokers_left_raises():
    single_broker_assigner = ReplicaAssigner([Broker("only-broker", rack="rack-a")])
    assignment = single_broker_assigner.assign(num_partitions=2, replication_factor=1)
    with pytest.raises(InsufficientBrokersError):
        single_broker_assigner.rebalance_after_broker_removal(assignment, "only-broker")


def test_rebalance_distributes_load_to_least_loaded_broker():
    brokers = [Broker("b1", rack="r1"), Broker("b2", rack="r1"), Broker("b3", rack="r1")]
    assigner = ReplicaAssigner(brokers)
    # particao fixa: b1 tem muitas replicas, b2 nenhuma
    assignment = {
        0: ["b1", "b3"],
        1: ["b1", "b3"],
        2: ["b1", "b3"],
    }
    new_assignment = assigner.rebalance_after_broker_removal(assignment, "b3")
    # b2 nao tinha carga nenhuma, deveria receber as 3 substituicoes
    assert all("b2" in replicas for replicas in new_assignment.values())
