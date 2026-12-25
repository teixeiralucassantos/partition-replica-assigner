# Partition Replica Assigner

Atribuidor de replicas de particoes a brokers com reconhecimento de rack
(rack-awareness) e rotacao de lideres, no estilo do algoritmo de
atribuicao de particoes do Apache Kafka.

## Funcionalidades

- `assign(num_particoes, fator_replicacao)`: atribui replicas de cada
  particao a brokers distintos, preferindo brokers de racks diferentes
  entre si; o lider (primeiro da lista) e rotacionado entre particoes.
- `rebalance_after_broker_removal(assignment, broker_id)`: quando um
  broker e removido do cluster, reatribui as replicas que estavam nele
  para o broker restante com menor carga atual, evitando duplicar um
  broker ja presente na mesma particao.
- `leader_distribution(assignment)`: calcula quantas particoes cada
  broker lidera, para auditar o balanceamento de carga de escrita.

## Problema resolvido / Arquitetura

Em um sistema de mensageria particionado e replicado (como o Kafka), cada
particao tem multiplas copias (replicas) em brokers diferentes para
tolerancia a falhas, e uma delas e eleita lider (recebe todas as
escritas). Dois problemas de design surgem: (1) se todas as replicas de
uma particao ficarem no mesmo rack/zona de disponibilidade, a queda desse
rack derruba a particao inteira — por isso a atribuicao prefere
distribuir replicas entre racks diferentes; (2) se um unico broker for
lider de todas as particoes, ele vira um gargalo de escrita — por isso os
lideres sao rotacionados round-robin entre brokers. Quando um broker sai
do cluster, suas replicas precisam ser redistribuidas rapidamente para
restaurar o fator de replicacao, preferindo o broker com menos carga para
nao criar um novo desequilibrio.

- `src/replica_assigner/assigner.py` — `ReplicaAssigner`: toda a logica
  de atribuicao inicial e de rebalanceamento apos remocao de broker.

## Instalacao

```powershell
pip install -r requirements.txt
```

## Uso

```python
from replica_assigner.assigner import ReplicaAssigner, Broker

brokers = [
    Broker("broker-1", rack="us-east-1a"),
    Broker("broker-2", rack="us-east-1a"),
    Broker("broker-3", rack="us-east-1b"),
]
assigner = ReplicaAssigner(brokers)

assignment = assigner.assign(num_partitions=6, replication_factor=2)
# {0: ["broker-1", "broker-3"], 1: ["broker-2", "broker-1"], ...}

# broker-2 caiu:
novo_assignment = assigner.rebalance_after_broker_removal(assignment, "broker-2")
```

## Testes

```powershell
pytest -v
```

11 testes cobrindo fator de replicacao respeitado, replicas distintas por
particao, preferencia por racks diferentes, rotacao e balanceamento de
lideres, e rebalanceamento apos remocao de broker (incluindo
distribuicao para o broker menos carregado e o caso de nao sobrar
nenhum broker).

## Limitacoes conhecidas

- Nao modela a transferencia fisica de dados entre brokers que um
  rebalanceamento real exigiria (apenas a decisao de qual broker deveria
  assumir cada replica).
- Algoritmo de atribuicao inicial e deterministico e simples
  (round-robin com preferencia de rack); nao otimiza para cenarios com
  capacidades de broker desiguais.

## Licenca

MIT
