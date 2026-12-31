# Calendar on microservices

You write an event in plain text, the system understands the date and the people, saves the event and sends notifications. Four services with message queues, sign-in, monitoring and access for AI agents. I built it lab by lab for the service-oriented architecture course at Igor Sikorsky KPI in autumn 2026.

![Grafana: response times, load per replica, business metrics and queue delay](docs/grafana.png)

## How it works

```mermaid
flowchart LR
  user([User]) --> G[nginx gateway]
  G --> U[User service] & N["NLP service ×3"] & C[Calendar service]
  C -->|checks the person| U
  C -->|parses the text| N
  C -->|event| Q[[RabbitMQ]] --> S[Notification service]
  S -->|answer| Q
```

- **Services find each other** through Consul. Three copies of the NLP service share the load.
- **A slow neighbour does not stop the rest.** A circuit breaker stops calls to a service that keeps failing.
- **No lost messages.** An event and its message are saved in one transaction (outbox) and sent afterwards.
- **Cancelled as a whole.** If a notification cannot be sent, the event is rolled back too (saga), and the message goes to a separate queue.
- **Sign-in** through Keycloak with PKCE. Each action needs its own permission.
- **AI agents** work with the calendar in three ways: function calling, an MCP server, and two agents that talk to each other (A2A). Checks before each call reject prompt injection and limit tokens.
- **Incidents** open by themselves: Prometheus notices slow answers or errors, and n8n creates a ticket.

![n8n: an alert becomes an incident ticket](docs/incidents.png)

## Run it

You need Docker and PowerShell. The script stops the other labs first.

```powershell
./run.ps1 6      # services with monitoring
./run.ps1 4      # AI agents and the MCP server
./run.ps1 stop
```

The gateway answers at http://localhost:8080 and the script prints the other addresses. For lab 4, copy `.env.example` to `.env` and put in your own language model key.

## Folders

Each lab runs on its own and shows one side of the system. The reports are in Ukrainian.

| Folder | What was added |
|---|---|
| [`1`](1) | Domain design: contexts and events |
| [`2`](2/soa-lab2) | Services, gateway, Consul, RabbitMQ |
| [`3`](3/soa-lab3) | Outbox, saga with rollback, dead-letter queue |
| [`4`](4/soa-lab4) | Function calling, MCP server, A2A agents |
| [`5`](5/soa-lab5) | Keycloak, permissions, CORS |
| [`6`](6/soa-lab6) | Prometheus, Grafana, Loki, automatic incidents |

All passwords in the code are for local demos only.
