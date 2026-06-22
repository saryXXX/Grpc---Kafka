%# Analyse du cahier des charges — Projet Microservices

## 1. Objectif général

Développer une application basée sur une architecture microservices en utilisant exclusivement Node.js.

L'application doit contenir :

- Au moins 3 microservices indépendants
- Une API Gateway
- Une interface cliente ou outil de test
- Apache Kafka
- gRPC
- REST
- GraphQL
- Une base de données dédiée par microservice
- Gestion du code sur GitHub

---

## 2. Architecture obligatoire

```text
Client
   |
   v
API Gateway
   |-------------------------|-------------------------|
   v                         v                         v
Microservice A          Microservice B          Microservice C
   |                         |                         |
 Database A             Database B              Database C

             Kafka (communication événementielle)
```

### Flux imposés

1. Client → API Gateway via REST ou GraphQL
2. API Gateway → Microservices via gRPC
3. Microservices ↔ Kafka pour les événements asynchrones
4. Chaque microservice possède sa propre base de données

---

## 3. Travail à réaliser

### Phase 1 : Choisir un sujet

Le sujet doit justifier l'utilisation de :

- REST
- GraphQL
- gRPC
- Kafka

Exemples :

- Marketplace e-commerce
- Réservation
- Formation en ligne
- Banque
- IoT
- Cybersécurité
- Hôpital
- Gestion de flotte

---

### Phase 2 : Concevoir les microservices

Créer au minimum 3 microservices.

Pour chacun :

- Responsabilité claire
- API gRPC
- Base de données indépendante
- Gestion d'erreurs simple
- Communication Kafka si nécessaire

Exemple (e-commerce) :

#### User Service

- Gestion des utilisateurs

#### Product Service

- Gestion des produits

#### Order Service

- Gestion des commandes

---

### Phase 3 : API Gateway

L'API Gateway doit :

#### REST

Fournir :

- GET
- POST
- PUT
- DELETE

#### GraphQL

Fournir :

- Schema GraphQL
- Queries
- Mutations

#### gRPC

Communiquer avec les microservices uniquement via gRPC.

Important :
La logique métier reste dans les microservices.

---

### Phase 4 : gRPC (partie la plus importante)

À réaliser :

#### Fichiers .proto

Créer un contrat pour chaque service.

Exemple :

```proto
service UserService {
  rpc GetUser(UserRequest) returns (UserResponse);
}
```

#### Implémentation

- Serveurs gRPC
- Clients gRPC
- Messages Protobuf

#### Validation

- Gateway → Service fonctionne
- Contrats cohérents
- Gestion des erreurs

---

### Phase 5 : Kafka

Créer des événements métier réels.

Pour chaque événement :

- Topic
- Producteur
- Consommateur
- Structure du message

Exemple :

Topic : order-created

Producteur :
- Order Service

Consommateurs :
- Product Service
- Notification Service

Message :

```json
{
  "orderId": 1,
  "userId": 5,
  "amount": 200
}
```

---

### Phase 6 : Bases de données

Bases autorisées :

#### SQL

- SQLite3

#### NoSQL

- RxDB

Chaque microservice doit posséder sa propre base.

---

## 4. Structure recommandée du projet

```text
project-root/
│
├── gateway/
│   ├── rest/
│   ├── graphql/
│   └── grpc-clients/
│
├── services/
│   ├── user-service/
│   │   ├── src/
│   │   ├── proto/
│   │   └── database/
│   │
│   ├── product-service/
│   │   ├── src/
│   │   ├── proto/
│   │   └── database/
│   │
│   └── order-service/
│       ├── src/
│       ├── proto/
│       └── database/
│
├── kafka/
│
├── docs/
│
├── docker/
│
└── README.md
```

---

## 5. Livrables obligatoires

### Code

- Dépôt GitHub complet

### Documentation

- README
- Architecture
- Documentation technique

### Technique

- Fichiers .proto
- Endpoints REST
- Schéma GraphQL
- Topics Kafka
- Description des bases

### Exécution

- Guide d'installation
- Guide d'exécution

---

## 6. Priorités de notation

### gRPC (5 points)

Priorité maximale.

À soigner :

- .proto
- Protobuf
- Services gRPC
- Communication Gateway ↔ Microservices

### REST (3 points)

- CRUD complet
- Endpoints cohérents

### GraphQL (3 points)

- Schéma propre
- Queries et mutations

### Kafka (3 points)

- Événements pertinents
- Producteurs/consommateurs

### Application globale (2 points)

- Fonctionnelle de bout en bout

### Bonus (4 points)

- Originalité
- Docker / Docker Compose
- Déploiement Cloud
- Collaboration GitHub équilibrée

---

## 7. Plan d'exécution conseillé

Semaine 1
- Choix du sujet
- Architecture
- Diagrammes

Semaine 2
- Développement des microservices
- Bases de données

Semaine 3
- gRPC
- Fichiers .proto

Semaine 4
- API Gateway REST

Semaine 5
- GraphQL

Semaine 6
- Kafka

Semaine 7
- Tests
- Documentation
- README

Semaine 8
- Dockerisation (optionnel)
- Préparation soutenance

---

## Conclusion

Pour maximiser la note :
1. Prioriser gRPC.
2. Concevoir un vrai scénario métier pour Kafka.
3. Maintenir une séparation stricte des responsabilités.
4. Documenter tous les contrats (.proto, REST, GraphQL, Kafka).
5. Utiliser GitHub avec des commits réguliers.
