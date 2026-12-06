#!/usr/bin/env bash
# Droits d'accès et quotas HDFS (lot 2, BG-26).
# Justification et calculs : docs/adr/006-droits-quotas-hdfs.md
#
# Deux groupes, déclarés au NameNode par correspondance statique (docker-compose.yml) :
#   data_eng : ingénieurs de données, lisent et écrivent toutes les couches (membres : hadoop, ingenieur)
#   analyst  : analystes, lisent la gold et rien d'autre (membre : analyste)
# Les jobs du pipeline tournent sous le compte de service "hadoop" (propriétaire de tout /data).
#
#   appliquer (par défaut) : pose propriétaires, droits, ACL et quotas. Idempotent : lancé par
#                            hdfs-init à chaque "docker compose up", juste après hdfs_arborescence.sh.
#   verifier               : teste chaque droit sous chaque utilisateur, dépasse volontairement un
#                            quota de test, et écrit docs/preuves/BG-26-droits-quotas.md
#
# Lancement manuel, depuis PowerShell à la racine du dépôt :
#   docker compose exec spark-client bash scripts/hdfs_droits_quotas.sh
#   docker compose exec spark-client bash scripts/hdfs_droits_quotas.sh verifier

set -euo pipefail

PROPRIETAIRE=hadoop
COUCHES_DATA_ENG=(/data/landing /data/bronze /data/silver /data/rejects /data/audit)
GOLD=/data/gold

# Quotas (calculs dans l'ADR 006). Un quota d'espace HDFS compte les octets répliqués (x3).
QUOTA_ESPACE_BRONZE=4g                 # environ 1,6 Go physiques attendus pour J1+J2+J3, marge x2
QUOTA_NOMS_CAPTEURS=50000              # 17 280 fichiers par jour de flux : environ 2,9 jours
QUOTA_NOMS_BATCH=1000                  # une livraison = moins de 20 noms (dossiers et fichiers)

appliquer() {
  # Racine : les membres de data_eng la parcourent et la listent ; analyst la traverse sans la lister.
  hdfs dfs -chown "${PROPRIETAIRE}:data_eng" /data
  hdfs dfs -chmod 750 /data
  hdfs dfs -setfacl -m group:analyst:--x /data

  # Couches réservées à data_eng : lecture et écriture pour le groupe, rien pour les autres.
  # L'ACL par défaut (default:) est héritée par tout ce que les jobs créeront ensuite.
  for COUCHE in "${COUCHES_DATA_ENG[@]}" "${GOLD}"; do
    hdfs dfs -chgrp -R data_eng "${COUCHE}"
    hdfs dfs -chmod 770 "${COUCHE}"
    hdfs dfs -setfacl -R -m group:data_eng:rwx "${COUCHE}"
    hdfs dfs -setfacl -m default:group:data_eng:rwx "${COUCHE}"
  done

  # Gold : en plus, lecture seule pour analyst, sur l'existant et sur ce qui sera écrit ensuite.
  hdfs dfs -setfacl -R -m group:analyst:r-x "${GOLD}"
  hdfs dfs -setfacl -m default:group:analyst:r-x "${GOLD}"

  # État technique du streaming : compte de service seulement.
  hdfs dfs -chown -R "${PROPRIETAIRE}:data_eng" /checkpoints
  hdfs dfs -chmod 700 /checkpoints

  hdfs dfsadmin -setSpaceQuota "${QUOTA_ESPACE_BRONZE}" /data/bronze
  hdfs dfsadmin -setQuota "${QUOTA_NOMS_CAPTEURS}" /data/landing/capteurs
  hdfs dfsadmin -setQuota "${QUOTA_NOMS_BATCH}" /data/landing/batch

  echo "Droits et quotas HDFS en place :"
  hdfs dfs -ls -d /data '/data/*' /checkpoints | awk '{print "  " $1, $3 ":" $4, $NF}'
  hdfs dfs -count -q -h -v /data/bronze /data/landing/capteurs /data/landing/batch | sed 's/^/  /'
}

# ------------------------------------------------------------------------------- verifier
RAPPORT=docs/preuves/BG-26-droits-quotas.md
TEST=_test_bg26
ECARTS=0

ecrire() { echo "$*" | tee -a "${RAPPORT}"; }

# Lance une commande HDFS sous un utilisateur (authentification "simple" : HADOOP_USER_NAME).
# « refusé » seulement si HDFS répond par un refus de droits ; toute autre erreur est signalée à part.
essai() {
  local utilisateur="$1"; shift
  if HADOOP_USER_NAME="${utilisateur}" "$@" >/dev/null 2>/tmp/bg26_err; then
    echo "autorisé"
  elif grep -qE "Permission denied|AccessControlException" /tmp/bg26_err; then
    echo "refusé"
  else
    echo "erreur ($(grep -v '^$' /tmp/bg26_err | tail -1 | cut -c1-80))"
  fi
}

verifier() {
  cd "$(dirname "$0")/.."
  mkdir -p docs/preuves
  : > "${RAPPORT}"
  ecrire "# Droits d'accès et quotas HDFS (BG-26) : vérification"
  ecrire ""
  ecrire "- **Date** : $(TZ=Europe/Paris date '+%Y-%m-%d %H:%M') (heure de Paris)"
  ecrire "- **Commande** : \`bash scripts/hdfs_droits_quotas.sh verifier\`"
  ecrire ""
  ecrire "## 1. Groupes vus par le NameNode"
  ecrire ""
  ecrire '```'
  hdfs groups hadoop ingenieur analyste inconnu 2>/dev/null | tee -a "${RAPPORT}"
  ecrire '```'
  ecrire ""
  ecrire "## 2. Droits posés"
  ecrire ""
  ecrire '```'
  hdfs dfs -ls -d /data '/data/*' /checkpoints 2>/dev/null | awk '{print $1, $3 ":" $4, $NF}' | tee -a "${RAPPORT}"
  ecrire '```'
  ecrire ""
  ecrire "ACL de la gold (héritées par tout ce qui y sera écrit) :"
  ecrire ""
  ecrire '```'
  hdfs dfs -getfacl "${GOLD}" 2>/dev/null | grep -v '^#' | grep -v '^$' | tee -a "${RAPPORT}"
  ecrire '```'
  ecrire ""

  # Fichiers de test écrits par le compte de service, comme le ferait un job.
  for D in /data/bronze /data/silver /data/rejects "${GOLD}"; do
    hdfs dfs -mkdir -p "${D}/${TEST}"
    echo "test BG-26" | hdfs dfs -put -f - "${D}/${TEST}/fichier.txt"
  done
  ecrire "Droits d'un fichier écrit dans la gold après la pose des ACL (héritage vérifié) :"
  ecrire ""
  ecrire '```'
  hdfs dfs -getfacl "${GOLD}/${TEST}/fichier.txt" 2>/dev/null | grep -v '^$' | tee -a "${RAPPORT}"
  ecrire '```'
  ecrire ""

  ecrire "## 3. Matrice des accès (essais réels sous chaque utilisateur)"
  ecrire ""
  ecrire "| Action | ingenieur (data_eng) | analyste (analyst) | inconnu (aucun groupe) | Attendu | Résultat |"
  ecrire "|---|---|---|---|---|---|"
  # libellé | commande | attendu ingenieur analyste inconnu
  ligne() {
    local libelle="$1" attendu="$2"; shift 2
    local a b c
    a=$(essai ingenieur "$@"); b=$(essai analyste "$@"); c=$(essai inconnu "$@")
    local obtenu="${a:0:1}${b:0:1}${c:0:1}"
    local verdict="OK"
    [ "${obtenu}" = "${attendu}" ] || { verdict="**ÉCART**"; ECARTS=$((ECARTS + 1)); }
    ecrire "| ${libelle} | ${a} | ${b} | ${c} | ${attendu} | ${verdict} |"
  }
  # a = autorisé, r = refusé (ordre : ingenieur, analyste, inconnu)
  ligne "Lister /data/bronze"            arr hdfs dfs -ls /data/bronze
  ligne "Écrire dans /data/bronze"       arr hdfs dfs -put -f /etc/hostname /data/bronze/${TEST}/ecrit_par_test.txt
  ligne "Lire un fichier de /data/silver" arr hdfs dfs -cat /data/silver/${TEST}/fichier.txt
  ligne "Lire un fichier de /data/rejects" arr hdfs dfs -cat /data/rejects/${TEST}/fichier.txt
  ligne "Lister /data/gold"              aar hdfs dfs -ls ${GOLD}
  ligne "Lire un fichier de /data/gold"  aar hdfs dfs -cat ${GOLD}/${TEST}/fichier.txt
  ligne "Écrire dans /data/gold"         arr hdfs dfs -put -f /etc/hostname ${GOLD}/${TEST}/ecrit_par_test.txt
  # Suppression : le fichier est recréé par le compte de service avant chaque essai.
  supprimer_gold() {
    echo x | HADOOP_USER_NAME=${PROPRIETAIRE} hdfs dfs -put -f - ${GOLD}/${TEST}/a_supprimer.txt
    hdfs dfs -rm -skipTrash ${GOLD}/${TEST}/a_supprimer.txt
  }
  ligne "Supprimer un fichier de /data/gold" arr supprimer_gold
  ligne "Lister /checkpoints"            rrr hdfs dfs -ls /checkpoints
  ecrire ""
  ecrire "Lecture de la colonne Attendu : 3 lettres pour ingenieur, analyste, inconnu ; a = autorisé, r = refusé."
  ecrire ""

  ecrire "## 4. Quotas"
  ecrire ""
  ecrire "Quotas posés sur les couches (\`hdfs dfs -count -q -h -v\`) :"
  ecrire ""
  ecrire '```'
  hdfs dfs -count -q -h -v /data/bronze /data/landing/capteurs /data/landing/batch 2>/dev/null | tee -a "${RAPPORT}"
  ecrire '```'
  ecrire ""
  ecrire "Dépassement volontaire, sur un dossier de test (\`/tmp/bg26_quota\`) pour ne pas remplir les vraies couches :"
  ecrire ""
  local Q=/tmp/bg26_quota
  hdfs dfs -rm -r -f -skipTrash "${Q}" >/dev/null 2>&1 || true
  hdfs dfs -mkdir -p "${Q}/noms" "${Q}/espace"
  hdfs dfsadmin -setQuota 3 "${Q}/noms" >/dev/null       # le dossier + 2 fichiers
  local i res
  for i in 1 2 3; do
    if echo "$i" | hdfs dfs -put - "${Q}/noms/f${i}.txt" 2>/tmp/bg26_err; then res="accepté"; else res="refusé : $(grep -i 'quota' /tmp/bg26_err | tail -1 | cut -c1-200 || true)"; fi
    ecrire "- Quota de 3 noms, fichier n° ${i} : ${res}"
  done
  hdfs dfsadmin -setSpaceQuota 256m "${Q}/espace" >/dev/null
  if echo "petit" | hdfs dfs -put - "${Q}/espace/petit.txt" 2>/tmp/bg26_err; then res="accepté"; else res="refusé : $(grep -i 'quota' /tmp/bg26_err | tail -1 | cut -c1-200 || true)"; fi
  ecrire "- Quota d'espace de 256 Mo, fichier de 6 octets : ${res}"
  ecrire "  (HDFS réserve un bloc entier par copie avant d'écrire : 128 Mo x 3 = 384 Mo > 256 Mo)"
  hdfs dfs -rm -r -f -skipTrash "${Q}" >/dev/null 2>&1 || true
  ecrire ""

  # Nettoyage des fichiers de test dans les couches.
  for D in /data/bronze /data/silver /data/rejects "${GOLD}"; do
    hdfs dfs -rm -r -f -skipTrash "${D}/${TEST}" >/dev/null 2>&1 || true
  done

  if [ "${ECARTS}" -eq 0 ]; then
    ecrire "**Bilan : toutes les vérifications sont conformes.**"
  else
    ecrire "**Bilan : ${ECARTS} écart(s) entre attendu et obtenu.**"
  fi
  echo
  echo "Résultat : ${RAPPORT}"
  [ "${ECARTS}" -eq 0 ]
}

case "${1:-appliquer}" in
  appliquer) appliquer ;;
  verifier)  verifier ;;
  *) echo "Usage : bash scripts/hdfs_droits_quotas.sh [appliquer | verifier]" >&2; exit 2 ;;
esac
