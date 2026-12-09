# TP 3 : Microservices, Apache Kafka et Sécurité OAuth2 / JWT (Gestion de Faculté)

[![Java](https://img.shields.io/badge/Java-21-orange.svg)](https://openjdk.org/projects/jdk/21/)
[![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.5.16-brightgreen.svg)](https://spring.io/projects/spring-boot)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-3.9.1%20(KRaft)-black.svg)](https://kafka.apache.org/)
[![MySQL](https://img.shields.io/badge/MySQL-8.x-blue.svg)](https://www.mysql.com/)
[![Security](https://img.shields.io/badge/Auth-OAuth2%20%2F%20JWT%20RS256-red.svg)](https://jwt.io/)

> **Université Abdelmalek Essaâdi** — Faculté Polydisciplinaire à Larache (Département Informatique)  
> **Formation :** Master DevOps et Cloud Computing – S3 | **Année Universitaire :** 2026 – 2027  
> **Module :** Architecture Orientée Services et APIs | **Encadrant :** Pr. Mohammed ACHKARI BEGDOURI  
> **Réalisé par :** Saad Alghem

---

## Table des matières

1. [Présentation et objectifs](#-présentation-et-objectifs)
2. [Architecture distribuée](#-architecture-distribuée)
3. [Stack technique](#-stack-technique)
4. [Sécurité OAuth2 / JWT (RS256 & JWKS)](#-sécurité-oauth2--jwt-rs256--jwks)
5. [Découplage des données et messagerie Kafka](#-découplage-des-données-et-messagerie-kafka)
6. [Guide d'installation et de lancement (macOS)](#-guide-dinstallation-et-de-lancement-macos)
7. [API REST & Documentation OpenAPI](#-api-rest--documentation-openapi)
8. [Recette fonctionnelle Postman (T01 – T16)](#-recette-fonctionnelle-postman-t01--t16)
9. [Points d'analyse et limites du TP](#-points-danalyse-et-limites-du-tp)
10. [Structure du dépôt](#-structure-du-dépôt)

---

## 🎯 Présentation et objectifs

Ce projet met en œuvre une architecture microservices complète pour la gestion d'une faculté (**Filières** et **Étudiants**) reposant sur trois services Spring Boot indépendants, le bus d'événements **Apache Kafka** (en mode **KRaft**, sans ZooKeeper) et une sécurisation distribuée **OAuth2 / JWT RS256**.

Les objectifs principaux sont :
- **Découplage des données (Database-per-Service) :** Supprimer toute relation JPA `@ManyToOne` ou clé étrangère SQL entre `filiere_db` et `etudiant_db`. Chaque étudiant stocke uniquement `filiereId` et s'appuie sur une projection locale synchronisée (`filieres_snapshot`).
- **Communication asynchrone par événements :** Publier les événements `CREATED`, `UPDATED` et `DELETED` sur le topic Kafka `faculte.filieres.v1` après commit SQL (`@TransactionalEventListener(phase = AFTER_COMMIT)`).
- **Sécurité distribuée asymétrique :** Signer les jetons (`accessToken` et `refreshToken`) via clé privée RSA dans `auth-service` et exposer la clé publique via JWKS (`/.well-known/jwks.json`) pour vérification par les Resource Servers.
- **Contrôle d'accès basé sur les rôles (RBAC) :** Distinguer finement l'authentification invalide (`401 Unauthorized`) du manque de privilèges (`403 Forbidden`) et des conflits métier (`409 Conflict`).

---

## 🏛 Architecture distribuée

```mermaid
flowchart LR
    Client["Client / Postman / Swagger"]

    subgraph Auth["auth-service (:9000)"]
        Login["POST /api/auth/login & /refresh"]
        JWKS["GET /.well-known/jwks.json"]
        Keys[("RSA Private/Public Key\n(keys/private.pem)")]
    end

    subgraph Filiere["filiere-service (:8081)"]
        FAPI["CRUD /api/filieres"]
        FPub["FiliereEventPublisher\n(AFTER_COMMIT)"]
        FDB[("MySQL\nfiliere_db")]
    end

    subgraph Kafka["Apache Kafka (:9092 - KRaft)"]
        Topic["Topic: faculte.filieres.v1\nClé = filiereId"]
    end

    subgraph Etudiant["etudiant-service (:8082)"]
        EAPI["CRUD /api/etudiants"]
        ECons["FiliereEventConsumer\n(etudiant-filiere-projection)"]
        EDB[("MySQL\netudiant_db\n(etudiants + filieres_snapshot)")]
    end

    Client -- "1. Login / Refresh" --> Login
    Client -- "2. Bearer JWT (RS256)" --> FAPI
    Client -- "2. Bearer JWT (RS256)" --> EAPI
    FAPI -. "Télécharge clé publique" .-> JWKS
    EAPI -. "Télécharge clé publique" .-> JWKS
    FAPI --> FDB
    FAPI --> FPub
    FPub -- "CREATED / UPDATED / DELETED" --> Topic
    Topic --> ECons
    ECons --> EDB
    EAPI --> EDB
```

| Composant | Port | Responsabilité principale | Persistance |
| :--- | :---: | :--- | :--- |
| **`auth-service`** | `9000` | Authentification, émission `accessToken` / `refreshToken` (RS256) et endpoint JWKS | Utilisateurs en mémoire (BCrypt) |
| **`filiere-service`** | `8081` | CRUD Filière et publication asynchrone des événements Kafka | MySQL (`filiere_db`) |
| **`etudiant-service`** | `8082` | CRUD Étudiant, consommation Kafka, projection locale et enrichissement | MySQL (`etudiant_db`) |
| **Apache Kafka** | `9092` | Broker de messages en mode KRaft (`faculte.filieres.v1`) | Logs KRaft locaux |

---

## 🛠 Stack technique

| Outil / Technologie | Version / Configuration | Rôle |
| :--- | :--- | :--- |
| **Système cible** | macOS (`zsh`) | Environnement d'exécution local |
| **Java / Maven** | Java 21 / Maven 3.9+ | Langage et build des microservices |
| **Spring Boot** | `3.5.16` | Web, Security, OAuth2 Resource Server, Data JPA, Validation |
| **Spring Kafka** | Intégré à Boot `3.5.16` | Producteur et consommateur d'événements JSON |
| **Apache Kafka** | `3.9.1` (mode KRaft) | Transport asynchrone sur `localhost:9092` |
| **MySQL Server** | `8.x` (port `3306`) | Bases indépendantes `filiere_db` et `etudiant_db` |
| **springdoc-openapi** | `2.8.17` | Documentation interactive Swagger UI |
| **Postman** | Collection dédiée | Tests automatisés et recette fonctionnelle |

---

## 🔐 Sécurité OAuth2 / JWT (RS256 & JWKS)

### Comptes de démonstration (`auth-service`)

Les utilisateurs sont configurés en mémoire avec hachage `BCryptPasswordEncoder` dans `SecurityConfig` :

| Identifiant | Mot de passe | Rôles attribués | Droits |
| :--- | :--- | :--- | :--- |
| `admin` | `admin123` | `ADMIN`, `USER` | Accès complet (listes, lecture unitaire, création, modification, suppression) |
| `user` | `user123` | `USER` | Lecture unitaire uniquement (`GET /api/filieres/{id}`, `GET /api/etudiants/{id}`) |

### Structure et validation des jetons JWT

La classe `RsaKeyGenerator` génère la paire de clés RSA (`auth-service/keys/private.pem` et `auth-service/keys/public.pem`). Seul `auth-service` détient la clé privée ; les Resource Servers valident chaque requête grâce à la clé publique récupérée sur `http://localhost:9000/.well-known/jwks.json`.

- **Access Token (`type: "access"`) :** Durée de validité de **15 minutes** (`900` secondes).
- **Refresh Token (`type: "refresh"`) :** Durée de validité de **7 jours** (utilisable uniquement sur `POST /api/auth/refresh`).
- **Claims vérifiés :**
  - `iss` : `http://localhost:9000`
  - `aud` : `faculte-api`
  - `exp` : Date d'expiration du jeton
  - `type` : Doit valoir `"access"` sur les API métier (un `refreshToken` est rejeté avec `401 Unauthorized`)
  - `roles` : Liste des rôles (`ADMIN`, `USER`) convertis avec le préfixe `ROLE_`

### Matrice des autorisations

| Endpoint / Action | Anonyme (sans JWT) | Rôle `USER` | Rôle `ADMIN` |
| :--- | :---: | :---: | :---: |
| `POST /api/auth/login` et `/api/auth/refresh` | ✅ Autorisé | ✅ Autorisé | ✅ Autorisé |
| `GET /.well-known/jwks.json` | ✅ Autorisé | ✅ Autorisé | ✅ Autorisé |
| `GET /api/filieres/{id}` et `GET /api/etudiants/{id}` | `401 Unauthorized` | ✅ `200 OK` | ✅ `200 OK` |
| `GET /api/filieres` et `GET /api/etudiants` (listes) | `401 Unauthorized` | `403 Forbidden` | ✅ `200 OK` |
| `POST` / `PUT` / `DELETE` (Filière & Étudiant) | `401 Unauthorized` | `403 Forbidden` | ✅ `201` / `200` / `204` |

---

## 📨 Découplage des données et messagerie Kafka

1. **Publication (`filiere-service`) :**
   - Lors d'un `POST`, `PUT` ou `DELETE` sur `/api/filieres`, `FiliereService` persiste la modification dans `filiere_db` puis émet un événement Spring.
   - `FiliereEventPublisher` écoute cet événement avec `@TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)` afin de ne publier vers Kafka qu'une fois la transaction SQL validée.
   - Le message JSON (`FiliereEvent`: `type`, `id`, `code`, `libelle`, `timestamp`) est envoyé sur le topic `faculte.filieres.v1` avec **`filiereId` comme clé Kafka** pour garantir l'ordre chronologique par filière dans une même partition.

2. **Consommation et projection (`etudiant-service`) :**
   - `FiliereEventConsumer` (groupe `etudiant-filiere-projection`) écoute `faculte.filieres.v1` et met à jour la table locale `filieres_snapshot` :
     - **`CREATED` / `UPDATED` :** Insertion ou mise à jour du `code` et du `libelle` avec `active = true`.
     - **`DELETED` :** La ligne est conservée dans `filieres_snapshot` avec **`active = false`** afin de préserver l'historique des étudiants déjà inscrits tout en bloquant toute nouvelle inscription (`409 Conflict`).
   - Lors d'un `GET /api/etudiants/{id}`, la réponse JSON est enrichie localement sans aucun appel REST synchrone vers `filiere-service` :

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

---

## 🚀 Guide d'installation et de lancement (macOS)

### 1. Prérequis

- **JDK 21+** et **Maven 3.9+**
- **MySQL 8.x** actif sur le port `3306`
- **Apache Kafka 3.9.1** (par exemple installé dans `~/kafka`)

### 2. Initialisation d'Apache Kafka (mode KRaft)

```bash
cd ~/kafka

# 1. Formatage unique du stockage KRaft (à faire une seule fois)
KAFKA_CLUSTER_ID=$(bin/kafka-storage.sh random-uuid)
bin/kafka-storage.sh format -t $KAFKA_CLUSTER_ID -c config/kraft/server.properties

# 2. Démarrage du broker Kafka sur localhost:9092
bin/kafka-server-start.sh config/kraft/server.properties
```

Dans un second terminal, créer et vérifier le topic `faculte.filieres.v1` :

```bash
cd ~/kafka

bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic faculte.filieres.v1 --partitions 1 --replication-factor 1

bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic faculte.filieres.v1
```

*(Optionnel)* Lancer un consumer console pour observer les événements en direct :

```bash
bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic faculte.filieres.v1 --from-beginning --property print.key=true
```

### 3. Initialisation des bases MySQL

Exécuter le script [`sql/00_init_mysql.sql`](sql/00_init_mysql.sql) pour créer les deux bases indépendantes `filiere_db` et `etudiant_db` :

```bash
mysql -u root -p < sql/00_init_mysql.sql
```

> **Note de configuration :** Les fichiers `application.yml` de `filiere-service` et `etudiant-service` utilisent par défaut `username: root` et `password: rootpassword`. Adaptez ces identifiants (ou utilisez l'utilisateur `faculte` / `faculte123` créé par le script SQL) selon votre instance MySQL locale.

### 4. Démarrage des microservices

Lancer les 3 services dans l'ordre (via IntelliJ IDEA ou Maven en ligne de commande dans 3 terminaux) :

```bash
# Terminal 1 : auth-service (Port 9000) - à démarrer en premier pour exposer JWKS
cd auth-service && mvn spring-boot:run

# Terminal 2 : filiere-service (Port 8081)
cd filiere-service && mvn spring-boot:run

# Terminal 3 : etudiant-service (Port 8082)
cd etudiant-service && mvn spring-boot:run
```

---

## 📡 API REST & Documentation OpenAPI

### Endpoints principaux

- **`auth-service` (`http://localhost:9000`)**
  - `POST /api/auth/login` — Authentification et génération de la paire `accessToken` / `refreshToken`
  - `POST /api/auth/refresh` — Renouvellement des jetons à partir d'un `refreshToken` valide
  - `GET /.well-known/jwks.json` — Exposition de la clé publique RSA au format JWK Set

- **`filiere-service` (`http://localhost:8081`)**
  - `GET /api/filieres` *(ADMIN)* — Liste de toutes les filières
  - `GET /api/filieres/{id}` *(USER / ADMIN)* — Détail d'une filière
  - `POST /api/filieres` *(ADMIN)* — Création + publication événement `CREATED`
  - `PUT /api/filieres/{id}` *(ADMIN)* — Mise à jour + publication événement `UPDATED`
  - `DELETE /api/filieres/{id}` *(ADMIN)* — Suppression + publication événement `DELETED`

- **`etudiant-service` (`http://localhost:8082`)**
  - `GET /api/etudiants` *(ADMIN)* — Liste de tous les étudiants enrichis
  - `GET /api/etudiants/{id}` *(USER / ADMIN)* — Détail d'un étudiant avec objet `filiere` local
  - `POST /api/etudiants` *(ADMIN)* — Création d'un étudiant (vérifie que la filière existe dans `filieres_snapshot` et que `active = true`)
  - `PUT /api/etudiants/{id}` *(ADMIN)* — Mise à jour d'un étudiant
  - `DELETE /api/etudiants/{id}` *(ADMIN)* — Suppression d'un étudiant

### Interfaces Swagger UI

- **Filière Service :** `http://localhost:8081/swagger-ui.html`
- **Étudiant Service :** `http://localhost:8082/swagger-ui.html`

---

## ✅ Recette fonctionnelle Postman (T01 – T16)

Importer la collection [`postman/TP3_Microservices_updated.postman_collection.json`](postman/TP3_Microservices_updated.postman_collection.json) dans Postman.

| N° | Requête / Scénario testé | Résultat attendu | Statut |
| :---: | :--- | :--- | :---: |
| **T01** | `POST /api/auth/login` avec `admin` valide | `200 OK` (`accessToken` + `refreshToken`) | ✅ Validé |
| **T02** | `POST /api/auth/login` avec mauvais mot de passe | `401 Unauthorized` | ✅ Validé |
| **T03** | `GET /api/filieres/{id}` sans jeton `Authorization` | `401 Unauthorized` | ✅ Validé |
| **T04** | `GET /api/filieres/{id}` avec rôle `USER` | `200 OK` | ✅ Validé |
| **T05** | `GET /api/filieres` (liste) avec rôle `USER` | `403 Forbidden` | ✅ Validé |
| **T06** | `POST /api/filieres` avec rôle `USER` | `403 Forbidden` | ✅ Validé |
| **T07** | `POST /api/filieres` avec rôle `ADMIN` | `201 Created` + événement `CREATED` | ✅ Validé |
| **T08** | `POST /api/filieres` avec un `code` déjà existant | `409 Conflict` | ✅ Validé |
| **T09** | `GET /api/etudiants/{id}` avec rôle `USER` | `200 OK` + filière imbriquée | ✅ Validé |
| **T10** | `PUT /api/filieres/{id}` avec rôle `ADMIN` | `200 OK` + événement `UPDATED` | ✅ Validé |
| **T11** | `DELETE /api/filieres/{id}` avec rôle `ADMIN` | `204 No Content` + snapshot `active=false` | ✅ Validé |
| **T12** | `POST /api/etudiants` avec filière inactive | `409 Conflict` | ✅ Validé |
| **T13** | `GET /api/etudiants/{id}` inexistant | `404 Not Found` | ✅ Validé |
| **T14** | Appel d'une API métier avec un `refreshToken` | `401 Unauthorized` (claim `type` interdit) | ✅ Validé |
| **T15** | `POST /api/auth/refresh` avec `refreshToken` valide | `200 OK` (nouveaux jetons) | ✅ Validé |
| **T16** | Appel d'une API métier avec `accessToken` altéré | `401 Unauthorized` (signature invalide) | ✅ Validé |

---

## 🧠 Points d'analyse et limites du TP

- **HTTP `401` vs `403` :** `401 Unauthorized` sanctionne une authentification absente ou invalide (pas de jeton, expiré, signature RSA altérée ou mauvais `type`), tandis que `403 Forbidden` signifie que le jeton est valide mais que le rôle (`USER`) est insuffisant pour l'opération demandée.
- **Cohérence éventuelle :** La projection `filieres_snapshot` peut présenter un léger délai asynchrone après un événement Kafka.
- **Garantie de livraison (`AFTER_COMMIT`) :** `@TransactionalEventListener(phase = AFTER_COMMIT)` empêche d'envoyer un événement si la transaction SQL échoue (rollback), mais en cas de panne du broker Kafka juste après le commit, le message peut être perdu. En production, l'ajout du pattern **Transactional Outbox** avec reprise et **Dead-Letter Topic (DLT)** permettrait de garantir une livraison fiable.
- **Sécurité avancée :** Pour un passage en production, il conviendrait également d'ajouter la rotation/révocation des refresh tokens ainsi que le chiffrement TLS et l'authentification SASL sur Kafka.

---

## 📁 Structure du dépôt

```text
TP3_Microservices/
├── auth-service/                 # Service d'authentification OAuth2 / JWT RS256 & JWKS (port 9000)
│   ├── keys/                     # Paire de clés RSA (private.pem, public.pem)
│   └── src/main/java/ma/uae/faculte/auth/
├── filiere-service/              # Microservice CRUD Filière & Producer Kafka (port 8081)
│   └── src/main/java/ma/uae/faculte/filiere/
├── etudiant-service/             # Microservice CRUD Étudiant & Consumer Kafka (port 8082)
│   └── src/main/java/ma/uae/faculte/etudiant/
├── kafka/
│   └── server.properties.reference
├── postman/
│   └── TP3_Microservices_updated.postman_collection.json
├── sql/
│   └── 00_init_mysql.sql         # Création de filiere_db, etudiant_db et utilisateur faculte
└── README.md
```
