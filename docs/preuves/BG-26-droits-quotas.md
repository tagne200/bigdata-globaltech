# Droits d'accès et quotas HDFS (BG-26) : vérification

- **Date** : 2026-12-06 17:10 (heure de Paris)
- **Commande** : `bash scripts/hdfs_droits_quotas.sh verifier`

## 1. Groupes vus par le NameNode

```
hadoop : data_eng
ingenieur : data_eng
analyste : analyst
inconnu :
```

## 2. Droits posés

```
drwxr-x---+ hadoop:data_eng /data
drwxrwx---+ hadoop:data_eng /data/audit
drwxrwx---+ hadoop:data_eng /data/bronze
drwxrwx---+ hadoop:data_eng /data/gold
drwxrwx---+ hadoop:data_eng /data/landing
drwxrwx---+ hadoop:data_eng /data/rejects
drwxrwx---+ hadoop:data_eng /data/silver
drwx------ hadoop:data_eng /checkpoints
```

ACL de la gold (héritées par tout ce qui y sera écrit) :

```
user::rwx
group::rwx
group:analyst:r-x
group:data_eng:rwx
mask::rwx
other::---
default:user::rwx
default:group::rwx
default:group:analyst:r-x
default:group:data_eng:rwx
default:mask::rwx
default:other::---
```

Droits d'un fichier écrit dans la gold après la pose des ACL (héritage vérifié) :

```
# file: /data/gold/_test_bg26/fichier.txt
# owner: hadoop
# group: data_eng
user::rw-
group::rwx	#effective:rw-
group:analyst:r-x	#effective:r--
group:data_eng:rwx	#effective:rw-
mask::rw-
other::---
```

## 3. Matrice des accès (essais réels sous chaque utilisateur)

| Action | ingenieur (data_eng) | analyste (analyst) | inconnu (aucun groupe) | Attendu | Résultat |
|---|---|---|---|---|---|
| Lister /data/bronze | autorisé | refusé | refusé | arr | OK |
| Écrire dans /data/bronze | autorisé | refusé | refusé | arr | OK |
| Lire un fichier de /data/silver | autorisé | refusé | refusé | arr | OK |
| Lire un fichier de /data/rejects | autorisé | refusé | refusé | arr | OK |
| Lister /data/gold | autorisé | autorisé | refusé | aar | OK |
| Lire un fichier de /data/gold | autorisé | autorisé | refusé | aar | OK |
| Écrire dans /data/gold | autorisé | refusé | refusé | arr | OK |
| Supprimer un fichier de /data/gold | autorisé | refusé | refusé | arr | OK |
| Lister /checkpoints | refusé | refusé | refusé | rrr | OK |

Lecture de la colonne Attendu : 3 lettres pour ingenieur, analyste, inconnu ; a = autorisé, r = refusé.

## 4. Quotas

Quotas posés sur les couches (`hdfs dfs -count -q -h -v`) :

```
       QUOTA       REM_QUOTA     SPACE_QUOTA REM_SPACE_QUOTA    DIR_COUNT   FILE_COUNT       CONTENT_SIZE PATHNAME
        none             inf             4 G           4.0 G           10            8              4.4 M /data/bronze
      48.8 K          48.7 K            none             inf            1          120              2.3 M /data/landing/capteurs
        1000             988            none             inf            6            6             18.5 M /data/landing/batch
```

Dépassement volontaire, sur un dossier de test (`/tmp/bg26_quota`) pour ne pas remplir les vraies couches :

- Quota de 3 noms, fichier n° 1 : accepté
- Quota de 3 noms, fichier n° 2 : accepté
- Quota de 3 noms, fichier n° 3 : refusé : put: The NameSpace quota (directories and files) of directory /tmp/bg26_quota/noms is exceeded: quota=3 file count=4
- Quota d'espace de 256 Mo, fichier de 6 octets : refusé : put: The DiskSpace quota of /tmp/bg26_quota/espace is exceeded: quota = 268435456 B = 256 MB but diskspace consumed = 402653184 B = 384 MB
  (HDFS réserve un bloc entier par copie avant d'écrire : 128 Mo x 3 = 384 Mo > 256 Mo)

**Bilan : toutes les vérifications sont conformes.**
