#!/bin/bash
# ==============================================================================
# Script simplificado de inicio para nodo JettraStore (Java 25 LTS - RF-37/RF-94)
# ==============================================================================
# Revisa /conf/microprofile-config.properties (o conf/ / config/) para resolver
# identidad, rol, IP, puertos gRPC/REST y verificar/crear unicamente los
# directorios jettra.storage.path y jettra.clusterstate.path (expandiendo $HOME y ~).
# Uso: ./start-node.sh [NODE_ID] [NODE_ROLE] [CLUSTER_CONFIG] [MICROPROFILE_CONFIG]
# ==============================================================================

docker build -t avbravo/jettrastore:1.0-SNAPSHOT .

 docker compose -f docker-compose-test-cluster-nodes.yml up -d
