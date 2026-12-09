# TP 3 : Microservices, Kafka et sécurité OAuth2 / JWT

Atelier guidé : Gestion de Faculté (Étudiant et Filière)

Master DevOps et Cloud Computing, module Architecture orientée services et APIs, Université Abdelmalek Essaadi.

Étudiant : **Saad ALGHEM** (CNE `dcc0036/25`)

## 1. Architecture

```
Authentification (9000)  --JWT RS256 / JWKS-->  Filière (8081)   Étudiant (8082)

Filière (8081) --publie--> Kafka (9092) topic faculte.filieres.v1 --consomme--> Étudiant (8082)
```

| Service | Port | Rôle | Base |
|---|---|---|---|
| auth-service | 9000 | Login, refresh, JWT RS256, JWKS | en mémoire |
| filiere-service | 8081 | CRUD Filière, publication Kafka | filiere_db |
| etudiant-service | 8082 | CRUD Étudiant, consommation Kafka, projection | etudiant_db |
| kafka | 9092 | Événements CREATED / UPDATED / DELETED | KRaft |

Il n'y a pas de relation JPA entre les deux bases. L'Étudiant stocke `filiereId` et une projection `filieres_snapshot` alimentée par Kafka.

## 2. Lancement

1. Kafka (KRaft) : `bin\windows\kafka-server-start.bat config\kraft\server.properties`
2. Topic : `kafka-topics.bat --bootstrap-server localhost:9092 --create --if-not-exists --topic faculte.filieres.v1 --partitions 1 --replication-factor 1`
3. MySQL : exécuter `sql/00_init_mysql.sql`
4. Démarrer dans l'ordre : `AuthApplication`, `FiliereApplication`, `EtudiantApplication`
5. Postman : importer `TP3_Microservices_updated.postman_collection.json`

Comptes de démonstration : `admin / admin123` (ADMIN, USER) et `user / user123` (USER).

## 3. Données de test

| Ressource | Valeurs |
|---|---|
| Filière | code `DCC`, libellé `DevOps and Cloud Computing` |
| Étudiant | nom `ALGHEM`, prénom `Saad`, cne `dcc0036/25` |

## 4. Recette Postman

Enregistrer chaque capture dans le dossier `screens/` sous le nom indiqué. Le nom du fichier est celui utilisé dans le lien d'image.

### Démarrage des applications et de Kafka

![Kafka topic décrit](screens/00_kafka_topic.png)
![Auth démarré (9000)](screens/00_auth_started.png)
![Filière démarré (8081)](screens/00_filiere_started.png)
![Étudiant démarré (8082)](screens/00_etudiant_started.png)

### Authentification

**T01 : login ADMIN, attendu 200 avec accessToken et refreshToken, expiresIn = 900**
![T01](screens/T01.png)

**T02 : mauvais mot de passe, attendu 401**
![T02](screens/T02.png)

**JWKS : `GET /.well-known/jwks.json`, attendu : clé publique RSA uniquement**
![JWKS](screens/JWKS.png)

**T15 : refresh valide, attendu 200 avec une nouvelle paire de jetons**
![T15](screens/T15.png)

### Filière

**T07 : POST filière ADMIN, attendu 201 et événement CREATED**
![T07](screens/T07.png)
![Kafka CREATED](screens/T07_kafka_created.png)

**T08 : code existant, attendu 409**
![T08](screens/T08.png)

**T03 : GET filière sans Authorization, attendu 401**
![T03](screens/T03.png)

**T04 : GET filière avec USER, attendu 200**
![T04](screens/T04.png)

**T05 : GET liste des filières avec USER, attendu 403**
![T05](screens/T05.png)

**T06 : POST filière avec USER, attendu 403**
![T06](screens/T06.png)

### Étudiant (projection Kafka)

**Table `filieres_snapshot` : code DCC, active = true**
![snapshot](screens/snapshot.png)

**Création de l'étudiant ALGHEM Saad, attendu 201**
![création étudiant](screens/etudiant_create.png)

**T09 : GET étudiant, attendu 200 avec filière imbriquée (code DCC)**
![T09](screens/T09.png)

**T13 : étudiant inexistant, attendu 404**
![T13](screens/T13.png)

### Sécurité des jetons

**T14 : refresh token sur une API métier, attendu 401**
![T14](screens/T14.png)

**T16 : access token altéré, attendu 401**
![T16](screens/T16.png)

### Modification et suppression

**T10 : PUT filière, attendu 200 et événement UPDATED**
![T10](screens/T10.png)
![Kafka UPDATED](screens/T10_kafka_updated.png)

**T11 : DELETE filière, attendu 204 et événement DELETED, snapshot active = false**
![T11](screens/T11.png)
![snapshot inactive](screens/T11_snapshot_inactive.png)

**T12 : étudiant sur une filière inactive, attendu 409**
![T12](screens/T12.png)

## 5. Réponse enrichie attendue

```json
{
  "id": 1,
  "nom": "ALGHEM",
  "prenom": "Saad",
  "cne": "dcc0036/25",
  "filiere": {
    "id": 1,
    "code": "DCC",
    "libelle": "DevOps and Cloud Computing",
    "active": true
  }
}
```

Les `id` peuvent être différents selon votre base.

## 6. Différence entre 401 et 403

- **401** : l'authentification est absente ou invalide (pas de JWT, signature fausse, jeton expiré, refresh token présenté à la place d'un access token).
- **403** : l'utilisateur est authentifié, mais son rôle ne lui donne pas le droit (USER qui appelle `POST /api/filieres`).

## 7. Limites du TP

- Consistance éventuelle : la projection peut être en retard de quelques instants après un POST filière.
- Kafka en PLAINTEXT, adapté au poste de TP seulement.
- Refresh tokens sans rotation ni révocation.