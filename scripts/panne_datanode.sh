#!/usr/bin/env bash
# Panne d'un DataNode : détection, impact et retour à la normale (lot 8, BG-57).
# Fiche d'incident : docs/incidents/BG-57-panne-datanode.md
#
# Le test se déroule en trois temps. Entre deux temps, on arrête ou on redémarre le DataNode
# depuis PowerShell, à la racine du dépôt (le conteneur spark-client ne pilote pas Docker) :
#
#   docker compose exec spark-client bash scripts/panne_datanode.sh avant
#   docker compose stop datanode2
#   docker compose exec spark-client bash scripts/panne_datanode.sh pendant   # 11 à 16 min
#   docker compose start datanode2
#   docker compose exec spark-client bash scripts/panne_datanode.sh apres
#   docker compose exec spark-client bash scripts/panne_datanode.sh nettoyer  # facultatif
#
# Panne pendant un job Spark sur YARN (rejeu de l'ingestion bronze de J1, idempotent) :
#   docker compose exec spark-client bash scripts/panne_datanode.sh job reference
#   docker compose exec spark-client bash scripts/panne_datanode.sh job panne
# En mode « panne », le script arrête lui-même le DataNode 8 s après le passage du job à l'état
# RUNNING (hdfs dfsadmin -shutdownDatanode), ce qui date l'arrêt à la seconde près. Docker relance
# ensuite le conteneur tout seul (restart: unless-stopped) ; le délai se lit dans son journal.
# Les résultats s'ajoutent à docs/preuves/BG-57-panne-datanode.md (section 4).
#
# Chaque temps ajoute ses mesures à docs/preuves/BG-57-panne-datanode.md (le temps « avant »
# recommence le fichier). Les fichiers de test sont dans /tmp/bg57 sur HDFS, hors des couches
# de données : le test ne touche ni bronze, ni silver, ni gold.

set -euo pipefail
cd "$(dirname "$0")/.."

PHASE="${1:-}"
DN_ARRETE="${2:-datanode2}"          # nom du DataNode arrêté, pour le rapport seulement
DN_JOB=datanode2                     # DataNode arrêté par le script en mode « job panne »
HDFS_DIR=/tmp/bg57
FICHIER="${HDFS_DIR}/fichier_300mo.bin"           # 3 blocs : 128 + 128 + 44 Mo
ECRIT="${HDFS_DIR}/ecrit_pendant_panne.bin"       # écrit alors que le DataNode est arrêté
LOCAL=/tmp/bg57
RAPPORT=docs/preuves/BG-57-panne-datanode.md
ATTENTE_DETECTION=900                # secondes ; le délai théorique est de 630 s
ATTENTE_RETOUR=600
mkdir -p "${LOCAL}" docs/preuves

heure() { TZ=Europe/Paris date '+%Y-%m-%d %H:%M:%S'; }
sec() { date +%s; }
ms() { date +%s%3N; }
ecrire() { echo "$*" | tee -a "${RAPPORT}"; }

nb_vivants() { hdfs dfsadmin -report 2>/dev/null | sed -n 's/^Live datanodes (\([0-9]*\)).*/\1/p' | head -1 || true; }
nb_morts() { hdfs dfsadmin -report 2>/dev/null | sed -n 's/^Dead datanodes (\([0-9]*\)).*/\1/p' | head -1 || true; }
nb_sous_repliques() {
  hdfs fsck / 2>/dev/null | sed -n 's/.*Under-replicated blocks:[[:space:]]*\([0-9]*\).*/\1/p' | head -1 || true
}

# Plus petit nombre de copies vivantes parmi les blocs d'un fichier.
copies_min() {
  hdfs fsck "$1" -files -blocks -locations 2>/dev/null \
    | sed -n 's/.*Live_repl=\([0-9]*\).*/\1/p' | sort -n | head -1 || true
}
# Dernier signal (heartbeat) reçu du DataNode mort, en secondes depuis 1970.
dernier_signal() {
  local texte
  texte=$(hdfs dfsadmin -report -dead 2>/dev/null | sed -n 's/^Last contact: //p' | head -1 || true)
  [ -n "${texte}" ] && date -d "${texte}" +%s 2>/dev/null || true
}
hhmmss() { TZ=Europe/Paris date -d "@$1" '+%H:%M:%S'; }

# Résumé de hdfs fsck sur tout HDFS, en bloc de code Markdown.
resume_fsck() {
  ecrire '```'
  hdfs fsck / 2>/dev/null \
    | grep -E "Status:|Number of data-nodes|Total blocks \(validated\)|Under-replicated blocks|Missing blocks:|Corrupt blocks:|Average block replication" \
    | sed 's/^[[:space:]]*//' | head -8 | tee -a "${RAPPORT}" || true
  ecrire '```'
}

# Nombre de copies vivantes de chaque bloc d'un fichier (Live_repl), une ligne par bloc.
copies_par_bloc() {
  ecrire '```'
  hdfs fsck "$1" -files -blocks -locations 2>/dev/null \
    | grep -E "Live_repl" \
    | sed -E 's/^([0-9]+)\. .*(blk_[0-9]+)_[0-9]+ len=([0-9]+) Live_repl=([0-9]+).*/bloc \1 (\2) : \3 octets, \4 copies vivantes/' \
    | tee -a "${RAPPORT}" || true
  ecrire '```'
}

# Lit un fichier HDFS en entier et compare son md5 à celui de l'original.
lire() {
  local chemin="$1" attendu="$2" debut somme
  debut=$(ms)
  if somme=$(hdfs dfs -cat "${chemin}" 2>/dev/null | md5sum | cut -d' ' -f1) && [ "${somme}" = "${attendu}" ]; then
    echo "lisible en $(( $(ms) - debut )) ms, md5 identique à l'original"
  else
    echo "ÉCHEC de lecture ou md5 différent (${somme:-aucun}) après $(( $(ms) - debut )) ms"
  fi
}


# ---------------------------------------------------------------------------------- job
# Lance le rejeu de l'ingestion bronze de J1 sur YARN et note durée, code retour, lignes BILAN
# et traces côté exécuteurs d'un DataNode injoignable (journaux YARN agrégés).
lancer_job() {
  local mode="$1" debut fin code app traces
  rm -f "${LOCAL}/job_${mode}.fini"
  debut=$(sec)
  set +e
  spark-submit --conf spark.ui.showConsoleProgress=false src/bronze/ingestion.py --livraison J1 \
    > "${LOCAL}/job_${mode}.log" 2>&1
  code=$?
  set -e
  fin=$(sec)
  app=$(grep -o 'application_[0-9]*_[0-9]*' "${LOCAL}/job_${mode}.log" | head -1 || true)
  traces="?"
  if [ -n "${app}" ]; then
    local essai_logs
    for essai_logs in 1 2 3 4 5 6; do   # YARN agrège les journaux des exécuteurs après la fin du job
      sleep 10
      yarn logs -applicationId "${app}" > "${LOCAL}/job_${mode}.yarn.log" 2>/dev/null && [ -s "${LOCAL}/job_${mode}.yarn.log" ] && break
    done
    traces=$(cat "${LOCAL}/job_${mode}.yarn.log" "${LOCAL}/job_${mode}.log" 2>/dev/null \
      | grep -cE "Excluding datanode|createBlockOutputStream|Failed to connect to|Connection refused|No route to host" || true)
  fi
  {
    echo "### Job « ${mode} » : $(hhmmss "${debut}") à $(hhmmss "${fin}"), $(( fin - debut )) s, code retour ${code}"
    echo ""
    echo "- Application YARN : ${app:-?}"
    echo "- Lignes mentionnant un DataNode injoignable (exceptions comprises) dans les journaux YARN : ${traces}"
    echo "- Tâches relancées par Spark : $(grep -c 'Lost task' "${LOCAL}/job_${mode}.log" || true)"
    echo ""
    echo '```'
    grep '^BILAN' "${LOCAL}/job_${mode}.log" || echo "(aucune ligne BILAN)"
    echo '```'
    echo ""
  } >> "${RAPPORT}"
  echo "${code}" > "${LOCAL}/job_${mode}.fini"
}

case "${PHASE}" in
# ------------------------------------------------------------------------------- avant
avant)
  VIVANTS=$(nb_vivants)
  if [ "${VIVANTS}" != "3" ]; then
    echo "Il faut 3 DataNodes vivants avant le test (vivants : ${VIVANTS:-?}). Lancer : docker compose up -d" >&2
    exit 1
  fi
  BATTEMENT=$(hdfs getconf -confKey dfs.heartbeat.interval 2>/dev/null | tr -dc '0-9')
  RECHECK_MS=$(hdfs getconf -confKey dfs.namenode.heartbeat.recheck-interval 2>/dev/null | tr -dc '0-9')
  REPLICATION=$(hdfs getconf -confKey dfs.replication 2>/dev/null | tr -dc '0-9')
  THEORIE=$(( 2 * RECHECK_MS / 1000 + 10 * BATTEMENT ))

  : > "${RAPPORT}"
  ecrire "# Panne d'un DataNode (BG-57) : mesures brutes"
  ecrire ""
  ecrire "- **Commande** : \`bash scripts/panne_datanode.sh avant | pendant | apres\`"
  ecrire "- **Cluster** : ${VIVANTS} DataNodes vivants, réplication par défaut ${REPLICATION}"
  ecrire "- **Détection d'un DataNode mort** : battement toutes les ${BATTEMENT} s, revérification toutes les $(( RECHECK_MS / 1000 )) s,"
  ecrire "  soit 2 x $(( RECHECK_MS / 1000 )) + 10 x ${BATTEMENT} = **${THEORIE} s** de silence avant que le NameNode déclare le nœud mort."
  ecrire ""
  ecrire "## 1. Avant la panne ($(heure))"
  ecrire ""

  dd if=/dev/urandom of="${LOCAL}/fichier_300mo.bin" bs=1M count=300 status=none
  md5sum "${LOCAL}/fichier_300mo.bin" | cut -d' ' -f1 > "${LOCAL}/fichier_300mo.md5"
  hdfs dfs -mkdir -p "${HDFS_DIR}"
  DEBUT=$(ms)
  hdfs dfs -put -f "${LOCAL}/fichier_300mo.bin" "${FICHIER}"
  ecrire "Fichier de test \`${FICHIER}\` (300 Mo aléatoires) écrit en $(( $(ms) - DEBUT )) ms. Copies de chaque bloc :"
  ecrire ""
  copies_par_bloc "${FICHIER}"
  ecrire ""
  ecrire "Lecture : $(lire "${FICHIER}" "$(cat "${LOCAL}/fichier_300mo.md5")")."
  ecrire ""
  ecrire "État de tout HDFS :"
  ecrire ""
  resume_fsck
  ecrire ""
  echo
  echo "Étape suivante, dans PowerShell :  docker compose stop ${DN_ARRETE}"
  echo "puis tout de suite :              docker compose exec spark-client bash scripts/panne_datanode.sh pendant"
  ;;

# ------------------------------------------------------------------------------ pendant
pendant)
  [ -f "${LOCAL}/fichier_300mo.md5" ] || { echo "Lancer d'abord le temps « avant »." >&2; exit 1; }
  MD5=$(cat "${LOCAL}/fichier_300mo.md5")
  T0=$(sec)
  ecrire "## 2. Pendant la panne : ${DN_ARRETE} arrêté (début des mesures $(heure))"
  ecrire ""
  ecrire "### 2.1 Dans la première minute (le NameNode ne sait pas encore que le nœud est arrêté)"
  ecrire ""
  ecrire "- DataNodes vus vivants par le NameNode : $(nb_vivants)"
  ecrire "- Lecture du fichier de test : $(lire "${FICHIER}" "${MD5}")"

  dd if=/dev/urandom of="${LOCAL}/ecrit.bin" bs=1M count=64 status=none
  md5sum "${LOCAL}/ecrit.bin" | cut -d' ' -f1 > "${LOCAL}/ecrit.md5"
  DEBUT=$(ms)
  if hdfs dfs -put -f "${LOCAL}/ecrit.bin" "${ECRIT}" 2>"${LOCAL}/ecrit.err"; then
    ecrire "- Écriture d'un nouveau fichier de 64 Mo : réussie en $(( $(ms) - DEBUT )) ms"
  else
    ecrire "- Écriture d'un nouveau fichier de 64 Mo : ÉCHEC après $(( $(ms) - DEBUT )) ms ($(tail -1 "${LOCAL}/ecrit.err"))"
  fi
  ecrire ""
  ecrire "Copies du fichier écrit pendant la panne, juste après l'écriture :"
  ecrire ""
  copies_par_bloc "${ECRIT}"
  ecrire ""
  sleep 15
  ecrire "Les mêmes, 15 s plus tard :"
  ecrire ""
  copies_par_bloc "${ECRIT}"
  ecrire ""

  echo "Attente de la détection par le NameNode (environ 10 min 30 s, contrôle toutes les 10 s)..."
  MORTS=0
  while [ $(( $(sec) - T0 )) -lt ${ATTENTE_DETECTION} ]; do
    MORTS=$(nb_morts); MORTS=${MORTS:-0}
    [ "${MORTS}" -ge 1 ] && break
    sleep 10
    [ $(( ($(sec) - T0) % 60 )) -lt 10 ] && echo "  ... $(( $(sec) - T0 )) s, toujours aucun DataNode déclaré mort"
  done
  DETECTION=$(( $(sec) - T0 ))
  SIGNAL=$(dernier_signal)

  # Le rapport affiche le nœud « mort » dès 630 s de silence, mais le NameNode ne retire ses blocs
  # qu'au passage suivant de sa vérification périodique (toutes les 300 s). On attend ce retrait :
  # c'est seulement là que les copies disparaissent et que HDFS cherche à re-répliquer.
  echo "Nœud déclaré mort ; attente du retrait de ses blocs par le NameNode (jusqu'à 5 min)..."
  while [ "$(copies_min "${FICHIER}")" = "3" ] && [ $(( $(sec) - T0 )) -lt $(( ATTENTE_DETECTION + 360 )) ]; do
    sleep 10
  done
  RETRAIT=$(( $(sec) - T0 ))

  ecrire "### 2.2 Après la détection"
  ecrire ""
  if [ "${MORTS}" -ge 1 ]; then
    if [ -n "${SIGNAL}" ]; then
      ecrire "- Dernier signal du DataNode reçu à $(hhmmss "${SIGNAL}") (heure de Paris)"
      ecrire "- Affiché mort par \`hdfs dfsadmin -report\` à $(hhmmss $(( T0 + DETECTION ))), soit **$(( T0 + DETECTION - SIGNAL )) s** après son dernier signal"
      ecrire "- Ses blocs retirés par le NameNode (copies du fichier de test < 3) vers $(hhmmss $(( T0 + RETRAIT ))), soit **$(( T0 + RETRAIT - SIGNAL )) s** après son dernier signal"
    else
      ecrire "- Affiché mort après **${DETECTION} s**, blocs retirés après **${RETRAIT} s** (depuis le début des mesures)"
    fi
  else
    ecrire "- Aucun DataNode déclaré mort après ${DETECTION} s (limite d'attente atteinte)"
  fi
  ecrire "- Blocs sous-répliqués dans tout HDFS : $(nb_sous_repliques)"
  ecrire "- DataNodes vivants : $(nb_vivants), morts : $(nb_morts)"
  ecrire "- Lecture du fichier de test : $(lire "${FICHIER}" "${MD5}")"
  ecrire "- Lecture du fichier écrit pendant la panne : $(lire "${ECRIT}" "$(cat "${LOCAL}/ecrit.md5")")"
  ecrire ""
  ecrire "Copies du fichier de test une fois les blocs du nœud retirés :"
  ecrire ""
  copies_par_bloc "${FICHIER}"
  ecrire ""
  ecrire "État de tout HDFS :"
  ecrire ""
  resume_fsck
  ecrire ""
  echo
  echo "Étape suivante, dans PowerShell :  docker compose start ${DN_ARRETE}"
  echo "puis :                            docker compose exec spark-client bash scripts/panne_datanode.sh apres"
  ;;

# -------------------------------------------------------------------------------- apres
apres)
  [ -f "${LOCAL}/fichier_300mo.md5" ] || { echo "Lancer d'abord les temps « avant » et « pendant »." >&2; exit 1; }
  T0=$(sec)
  ecrire "## 3. Retour à la normale : ${DN_ARRETE} redémarré (début des mesures $(heure))"
  ecrire ""
  while [ "$(nb_vivants)" != "3" ] && [ $(( $(sec) - T0 )) -lt ${ATTENTE_RETOUR} ]; do sleep 5; done
  RETOUR=$(( $(sec) - T0 ))
  SOUS=$(nb_sous_repliques)
  while [ "${SOUS:-1}" != "0" ] && [ $(( $(sec) - T0 )) -lt ${ATTENTE_RETOUR} ]; do sleep 5; SOUS=$(nb_sous_repliques); done
  REPLIQUE=$(( $(sec) - T0 ))

  ecrire "- DataNode de nouveau vivant pour le NameNode après **${RETOUR} s** (3 vivants : $( [ "$(nb_vivants)" = "3" ] && echo oui || echo non ))"
  ecrire "- Plus aucun bloc sous-répliqué après **${REPLIQUE} s** (blocs sous-répliqués restants : ${SOUS:-?})"
  ecrire "- Lecture du fichier de test : $(lire "${FICHIER}" "$(cat "${LOCAL}/fichier_300mo.md5")")"
  if [ -f "${LOCAL}/ecrit.md5" ]; then
    ecrire "- Lecture du fichier écrit pendant la panne : $(lire "${ECRIT}" "$(cat "${LOCAL}/ecrit.md5")")"
  fi
  ecrire ""
  ecrire "Copies du fichier de test :"
  ecrire ""
  copies_par_bloc "${FICHIER}"
  ecrire ""
  ecrire "Copies du fichier écrit pendant la panne :"
  ecrire ""
  copies_par_bloc "${ECRIT}"
  ecrire ""
  ecrire "État de tout HDFS :"
  ecrire ""
  resume_fsck
  echo
  echo "Test terminé. Résultat : ${RAPPORT}"
  ;;

job)
  case "${2:-}" in
    reference)
      grep -q "^## 4\." "${RAPPORT}" 2>/dev/null || {
        echo ""; echo "## 4. Panne pendant un job Spark"; echo ""
        echo "Rejeu de l'ingestion bronze de J1 sur YARN (idempotent, BG-25). Le job « reference » tourne avec"
        echo "3 DataNodes ; pendant le job « panne », le script arrête ${DN_JOB} en plein job."
        echo ""
      } >> "${RAPPORT}"
      lancer_job reference
      tail -n 12 "${RAPPORT}"
      ;;
    panne)
      lancer_job panne &
      PID_JOB=$!
      T0=$(sec); APP=""
      while [ $(( $(sec) - T0 )) -lt 180 ]; do
        APP=$(grep -o 'application_[0-9]*_[0-9]*' "${LOCAL}/job_panne.log" 2>/dev/null | head -1 || true)
        [ -n "${APP}" ] && yarn application -status "${APP}" 2>/dev/null | grep -q "State : RUNNING" && break
        sleep 1
      done
      DEBUT_RUNNING=$(sec)
      sleep 8
      ARRET=$(sec)
      hdfs dfsadmin -shutdownDatanode "${DN_JOB}:9867" || true
      wait "${PID_JOB}" || true
      # Chaque appel hdfs démarre une JVM (2 à 3 s) : trop lent pour suivre une relance Docker de
      # quelques secondes. Les heures exactes d'arrêt et de relance se lisent dans le journal du
      # DataNode : docker compose logs datanode2 | Select-String "shutdownDatanode|SHUTDOWN_MSG|block report"
      {
        echo "Chronologie de la panne pendant le job « panne » (heure de Paris) :"
        echo ""
        echo "- $(hhmmss "${DEBUT_RUNNING}") : application ${APP:-?} à l'état RUNNING"
        echo "- $(hhmmss "${ARRET}") : \`hdfs dfsadmin -shutdownDatanode ${DN_JOB}:9867\`"
        echo "- fin du job : voir l'en-tête du job « panne » ci-dessus ; code retour $(cat "${LOCAL}/job_panne.fini" 2>/dev/null || echo '?')"
        echo "- DataNodes vivants après le job : $(nb_vivants)"
        echo ""
        echo "Ce que les exécuteurs ont vu du DataNode arrêté (journaux YARN) :"
        echo ""
        echo '```'
        grep -hE "WARN DFSClient: Failed to connect to|Excluding datanode" "${LOCAL}/job_panne.yarn.log" "${LOCAL}/job_panne.log" 2>/dev/null \
          | cut -c1-220 || echo "(aucune)"
        echo '```'
        echo ""
      } | tee -a "${RAPPORT}"
      ;;
    *) echo "Usage : bash scripts/panne_datanode.sh job reference | panne" >&2; exit 2 ;;
  esac
  ;;

nettoyer)
  hdfs dfs -rm -r -f -skipTrash "${HDFS_DIR}"
  rm -rf "${LOCAL}"
  ;;

*)
  echo "Usage : bash scripts/panne_datanode.sh avant | pendant | apres | job <reference|panne> | nettoyer" >&2
  exit 2
  ;;
esac
