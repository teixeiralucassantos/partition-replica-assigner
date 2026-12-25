from dataclasses import dataclass
from typing import Dict, List, Optional


class InsufficientBrokersError(Exception):
    pass


class UnknownBrokerError(Exception):
    pass


@dataclass
class Broker:
    broker_id: str
    rack: str


class ReplicaAssigner:
    """Atribuidor de replicas de particoes a brokers, com reconhecimento de
    rack (rack-awareness), no estilo do algoritmo de atribuicao de
    particoes do Kafka: distribui as replicas de cada particao entre
    brokers de racks diferentes sempre que possivel, para que a perda de
    um rack inteiro (ex: uma zona de disponibilidade) nao derrube todas as
    replicas de uma particao ao mesmo tempo.

    O lider de cada particao (primeiro broker na lista de replicas) e
    rotacionado entre as particoes para distribuir a carga de escrita
    (apenas o lider recebe escritas em sistemas estilo Kafka) de forma
    equilibrada entre todos os brokers.
    """

    def __init__(self, brokers: List[Broker]):
        if not brokers:
            raise InsufficientBrokersError("e necessario pelo menos um broker")
        self._brokers = list(brokers)

    def assign(self, num_partitions: int, replication_factor: int) -> Dict[int, List[str]]:
        if replication_factor > len(self._brokers):
            raise InsufficientBrokersError(
                f"fator de replicacao {replication_factor} excede o numero de brokers disponiveis ({len(self._brokers)})"
            )

        assignment: Dict[int, List[str]] = {}
        broker_count = len(self._brokers)

        for partition in range(num_partitions):
            leader_offset = partition % broker_count
            replicas = self._pick_rack_aware_replicas(leader_offset, replication_factor)
            assignment[partition] = replicas

        return assignment

    def _pick_rack_aware_replicas(self, leader_offset: int, replication_factor: int) -> List[str]:
        ordered_brokers = self._brokers[leader_offset:] + self._brokers[:leader_offset]
        selected: List[Broker] = []
        used_racks: set = set()

        for broker in ordered_brokers:
            if len(selected) >= replication_factor:
                break
            if broker.rack not in used_racks:
                selected.append(broker)
                used_racks.add(broker.rack)

        if len(selected) < replication_factor:
            for broker in ordered_brokers:
                if len(selected) >= replication_factor:
                    break
                if broker not in selected:
                    selected.append(broker)

        return [b.broker_id for b in selected]

    def rebalance_after_broker_removal(
        self, assignment: Dict[int, List[str]], removed_broker_id: str
    ) -> Dict[int, List[str]]:
        """Reatribui as replicas que estavam no broker removido para o
        broker restante com menor numero de replicas atualmente
        atribuidas (balanceamento de carga), evitando repetir um broker ja
        presente na mesma particao."""
        remaining_brokers = [b for b in self._brokers if b.broker_id != removed_broker_id]
        if not remaining_brokers:
            raise InsufficientBrokersError("nao sobrou nenhum broker apos a remocao")

        load: Dict[str, int] = {b.broker_id: 0 for b in remaining_brokers}
        for replicas in assignment.values():
            for broker_id in replicas:
                if broker_id in load:
                    load[broker_id] += 1

        new_assignment: Dict[int, List[str]] = {}
        for partition, replicas in assignment.items():
            if removed_broker_id not in replicas:
                new_assignment[partition] = list(replicas)
                continue

            new_replicas = [r for r in replicas if r != removed_broker_id]
            candidates = sorted(
                (b.broker_id for b in remaining_brokers if b.broker_id not in new_replicas),
                key=lambda bid: load[bid],
            )
            if not candidates:
                raise InsufficientBrokersError(f"nenhum broker disponivel para substituir na particao {partition}")
            chosen = candidates[0]
            new_replicas.append(chosen)
            load[chosen] += 1
            new_assignment[partition] = new_replicas

        return new_assignment

    def leader_distribution(self, assignment: Dict[int, List[str]]) -> Dict[str, int]:
        counts: Dict[str, int] = {b.broker_id: 0 for b in self._brokers}
        for replicas in assignment.values():
            if replicas:
                counts[replicas[0]] = counts.get(replicas[0], 0) + 1
        return counts
