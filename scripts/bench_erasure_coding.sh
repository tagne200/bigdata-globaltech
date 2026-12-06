#!/usr/bin/env bash
# Réplication 3 contre erasure coding XOR-2-1 sur HDFS (lot 7, BG-52).
# Justification et décision : docs/adr/007-erasure-coding.md
#
# Mesures, sur deux dossiers HDFS identiques sauf leur politique de stockage :
#   /bench/ec/replication  : réplication 3 (politique par défaut du cluster)
#   /bench/ec/xor-2-1      : erasure coding XOR-2-1-1024k (2 blocs de données + 1 de parité)
#  1. ce que le cluster supporte (hdfs ec -verifyClusterSetup), pour XOR-2-1 et RS-3-2 ;
#  2. espace physique consommé pour un gros fichier (128 Mo par défaut) ;
#  3. temps d'écriture et de lecture (médiane de 3 essais), et intégrité (md5) ;
#  4. surcoût réel sur les fichiers du projet (petits fichiers de l'échantillon J1) ;
#  5. placement des blocs (hdfs fsck -files -blocks -locations).
# Résultat écrit dans docs/preuves/BG-52-replication-vs-erasure-coding.md
#
# Usage, depuis PowerShell à la racine du dépôt :
#   docker compose exec spark-client bash scripts/bench_erasure_coding.sh            # 128 Mo
#   docker compose exec spark-client bash scripts/bench_erasure_coding.sh 256        # 256 Mo
# Lecture pendant une panne (le résultat s'ajoute au rapport) :
#   docker compose stop datanode3
#   docker compose exec spark-client bash scripts/bench_erasure_coding.sh lecture 1
#   docker compose stop datanode2
#   docker compose exec spark-client bash scripts/bench_erasure_coding.sh lecture 2
#   docker compose start datanode2 datanode3

set -euo pipefail
cd "$(dirname "$0")/.."

BASE=/bench/ec
REP="${BASE}/replication"
EC="${BASE}/xor-2-1"
POLITIQUE=XOR-2-1-1024k
REPETITIONS=3
RAPPORT=docs/preuves/BG-52-replication-vs-erasure-coding.md
LOCAL=/tmp/bench_ec
mkdir -p "${LOCAL}" docs/preuves

ms() { date +%s%3N; }
mediane() { sort -n | awk '{v[NR]=$1} END {print v[int((NR+1)/2)]}'; }
md5_hdfs() { hdfs dfs -cat "$1" | md5sum | cut -d' ' -f1; }
taille_physique() { hdfs dfs -du -s "$1" | awk '{print $2}'; }
taille_logique() { hdfs dfs -du -s "$1" | awk '{print $1}'; }
mo() { awk -v o="$1" 'BEGIN {printf "%.1f", o / 1048576}'; }

# ------------------------------------------------------------------ mode « lecture » (panne)
if [ "${1:-}" = "lecture" ]; then
  ARRETES="${2:-?}"   # nombre de DataNodes arrêtés par l'utilisateur (pour le rapport)
  # Le NameNode ne déclare un DataNode mort qu'après ~10 min sans signal : on n'attend pas,
  # le client HDFS constate lui-même qu'il ne répond plus et lit ailleurs (ou reconstruit).
  LIGNES=""
  for DOSSIER in "${REP}" "${EC}"; do
    FICHIER="${DOSSIER}/gros.bin"
    DEBUT=$(ms)
    if SOMME=$(md5_hdfs "${FICHIER}" 2>/dev/null); then
      ETAT="lisible en $(( $(ms) - DEBUT )) ms"
      if [ -f "${LOCAL}/gros.md5" ] && [ "${SOMME}" != "$(cat "${LOCAL}/gros.md5")" ]; then
        ETAT="${ETAT}, md5 DIFFÉRENT de l'original"
      else
        ETAT="${ETAT}, md5 identique à l'original"
      fi
    else
      ETAT="ILLISIBLE"
    fi
    echo "LECTURE $(basename "${DOSSIER}") : ${ETAT}"
    LIGNES="${LIGNES}| ${ARRETES} | $(basename "${DOSSIER}") | ${ETAT} |"$'\n'
  done
  if [ -f "${RAPPORT}" ]; then
    if ! grep -q "^## 5. Lecture" "${RAPPORT}"; then
      { echo; echo "## 5. Lecture avec des DataNodes arrêtés (\`docker compose stop datanodeN\`)"; echo
        echo "| DataNodes arrêtés | Politique | Résultat |"; echo "|---|---|---|"; } >> "${RAPPORT}"
    fi
    printf "%s" "${LIGNES}" >> "${RAPPORT}"
    echo "Résultat ajouté à ${RAPPORT}"
  fi
  exit 0
fi

TAILLE_MO="${1:-128}"
TEMP=$(mktemp -d)

echo "== 1. Ce que le cluster supporte"
VIVANTS=$(hdfs dfsadmin -report -live 2>/dev/null | grep -oE 'Live datanodes \([0-9]+\)' | grep -oE '[0-9]+')
echo "   DataNodes vivants : ${VIVANTS}"
hdfs ec -enablePolicy -policy "${POLITIQUE}" >/dev/null 2>&1 || true
for P in "${POLITIQUE}" RS-3-2-1024k; do
  hdfs ec -verifyClusterSetup -policy "${P}" > "${TEMP}/verif_${P}.txt" 2>&1 || true
  echo "   ${P} : $(tr '\n' ' ' < "${TEMP}/verif_${P}.txt" | cut -c1-200)"
done

echo "== 2. Dossiers de test"
hdfs dfs -rm -r -f -skipTrash "${BASE}" >/dev/null
hdfs dfs -mkdir -p "${REP}" "${EC}"
hdfs ec -setPolicy -path "${REP}" -replicate >/dev/null
hdfs ec -setPolicy -path "${EC}" -policy "${POLITIQUE}" >/dev/null
POL_REP=$(hdfs ec -getPolicy -path "${REP}" 2>&1 | tail -1)
POL_EC=$(hdfs ec -getPolicy -path "${EC}" 2>&1 | tail -1)
echo "   ${REP} : ${POL_REP}"
echo "   ${EC} : ${POL_EC}"

echo "== 3. Gros fichier de ${TAILLE_MO} Mo : écriture, lecture, espace (${REPETITIONS} essais)"
# Octets aléatoires : HDFS ne compresse pas, mais un contenu aléatoire évite tout doute.
head -c "$(( TAILLE_MO * 1048576 ))" /dev/urandom > "${LOCAL}/gros.bin"
md5sum "${LOCAL}/gros.bin" | cut -d' ' -f1 > "${LOCAL}/gros.md5"
for MODE in replication xor-2-1; do
  DOSSIER="${BASE}/${MODE}"
  for I in $(seq 1 "${REPETITIONS}"); do
    D=$(ms); hdfs dfs -put -f "${LOCAL}/gros.bin" "${DOSSIER}/gros.bin"; echo $(( $(ms) - D )) >> "${TEMP}/${MODE}.ecriture"
    D=$(ms); hdfs dfs -cat "${DOSSIER}/gros.bin" > /dev/null;            echo $(( $(ms) - D )) >> "${TEMP}/${MODE}.lecture"
  done
  if [ "$(md5_hdfs "${DOSSIER}/gros.bin")" = "$(cat "${LOCAL}/gros.md5")" ]; then
    echo "identique" > "${TEMP}/${MODE}.md5"
  else
    echo "DIFFÉRENT" > "${TEMP}/${MODE}.md5"
  fi
  echo "   ${MODE} : écriture $(mediane < "${TEMP}/${MODE}.ecriture") ms, lecture $(mediane < "${TEMP}/${MODE}.lecture") ms, physique $(mo "$(taille_physique "${DOSSIER}/gros.bin")") Mo, md5 $(cat "${TEMP}/${MODE}.md5")"
done
hdfs fsck "${REP}/gros.bin" -files -blocks -locations 2>/dev/null > "${TEMP}/fsck_rep.txt" || true
hdfs fsck "${EC}/gros.bin" -files -blocks -locations 2>/dev/null > "${TEMP}/fsck_ec.txt" || true

echo "== 4. Fichiers réels du projet (échantillon J1)"
SOURCES=(data/echantillon/J1/commandes/commandes_J1_part-0001.csv
         data/echantillon/J1/commandes/commandes_J1_part-0003.csv
         data/echantillon/J1/logs_web/access_J1_part-0001.log
         data/echantillon/J1/clients/clients_J1.csv
         data/echantillon/J1/produits/produits_J1.csv)
for F in "${SOURCES[@]}"; do
  [ -f "${F}" ] || continue
  N=$(basename "${F}")
  hdfs dfs -put -f "${F}" "${REP}/${N}"
  hdfs dfs -put -f "${F}" "${EC}/${N}"
  echo "${N} $(taille_logique "${REP}/${N}") $(taille_physique "${REP}/${N}") $(taille_physique "${EC}/${N}")" >> "${TEMP}/petits.txt"
done
[ -s "${TEMP}/petits.txt" ] && awk '{printf "   %-28s %8.2f Mo : réplication x%.2f, XOR-2-1 x%.2f\n", $1, $2/1048576, $3/$2, $4/$2}' "${TEMP}/petits.txt"

# ------------------------------------------------------------------ rapport
LOG_REP=$(taille_logique "${REP}/gros.bin"); PHY_REP=$(taille_physique "${REP}/gros.bin")
PHY_EC=$(taille_physique "${EC}/gros.bin")
ratio() { awk -v a="$1" -v b="$2" 'BEGIN {printf "%.2f", a / b}'; }
{
  echo "# Réplication 3 contre erasure coding XOR-2-1 (BG-52)"
  echo
  echo "- **Date** : $(TZ=Europe/Paris date '+%Y-%m-%d %H:%M') (heure de Paris)"
  echo "- **Commande** : \`bash scripts/bench_erasure_coding.sh ${TAILLE_MO}\`"
  echo "- **Cluster** : ${VIVANTS} DataNodes vivants, blocs de 128 Mo, réplication par défaut 3"
  echo
  echo "## 1. Politiques supportées par le cluster (\`hdfs ec -verifyClusterSetup\`)"
  echo
  for P in "${POLITIQUE}" RS-3-2-1024k; do
    echo "- **${P}** : $(tr '\n' ' ' < "${TEMP}/verif_${P}.txt" | sed 's/  */ /g' | cut -c1-300)"
  done
  echo
  echo "## 2. Gros fichier de ${TAILLE_MO} Mo (médiane de ${REPETITIONS} essais)"
  echo
  echo "| Politique | Espace physique | Surcoût | Écriture | Lecture | Intégrité (md5) | Pannes de DataNode tolérées |"
  echo "|---|---|---|---|---|---|---|"
  echo "| Réplication 3 | $(mo "${PHY_REP}") Mo | x$(ratio "${PHY_REP}" "${LOG_REP}") | $(mediane < "${TEMP}/replication.ecriture") ms | $(mediane < "${TEMP}/replication.lecture") ms | $(cat "${TEMP}/replication.md5") | 2 |"
  echo "| XOR-2-1 | $(mo "${PHY_EC}") Mo | x$(ratio "${PHY_EC}" "${LOG_REP}") | $(mediane < "${TEMP}/xor-2-1.ecriture") ms | $(mediane < "${TEMP}/xor-2-1.lecture") ms | $(cat "${TEMP}/xor-2-1.md5") | 1 |"
  echo
  echo "Essais bruts (ms) : réplication écriture $(paste -sd/ "${TEMP}/replication.ecriture"), lecture $(paste -sd/ "${TEMP}/replication.lecture") ;"
  echo "XOR-2-1 écriture $(paste -sd/ "${TEMP}/xor-2-1.ecriture"), lecture $(paste -sd/ "${TEMP}/xor-2-1.lecture")."
  echo
  echo "Gain d'espace de XOR-2-1 sur ce fichier : $(awk -v r="${PHY_REP}" -v e="${PHY_EC}" 'BEGIN {printf "%.0f", (1 - e / r) * 100}') %."
  echo
  echo "## 3. Fichiers réels du projet (échantillon J1)"
  echo
  echo "| Fichier | Taille | Réplication 3 | XOR-2-1 |"
  echo "|---|---|---|---|"
  [ -s "${TEMP}/petits.txt" ] && awk '{printf "| %s | %.2f Mo | x%.2f | x%.2f |\n", $1, $2/1048576, $3/$2, $4/$2}' "${TEMP}/petits.txt"
  echo
  echo "## 4. Placement des blocs (\`hdfs fsck -files -blocks -locations\`)"
  echo
  echo "Réplication 3 : chaque bloc est copié en entier sur 3 DataNodes."
  echo
  echo '```'
  grep -E "blk_|Live_repl|Average block replication" "${TEMP}/fsck_rep.txt" | cut -c1-220 | head -6 || true
  echo '```'
  echo
  echo "XOR-2-1 : un groupe de blocs = 2 blocs internes de données + 1 de parité, un par DataNode."
  echo
  echo '```'
  grep -E "blk_|Live_repl|block group|Erasure Coding Policy" "${TEMP}/fsck_ec.txt" | cut -c1-220 | head -6 || true
  echo '```'
} > "${RAPPORT}"

echo
echo "Rapport écrit dans ${RAPPORT}"
echo "Pour nettoyer ensuite : hdfs dfs -rm -r -skipTrash ${BASE}"
