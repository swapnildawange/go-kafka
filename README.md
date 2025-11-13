# go-kafka-server

## Overview
The go-kafka-server is a simple Kafka server application built in Go. It provides functionalities for producing and consuming messages using Kafka.

## Project Structure
```
go-kafka-server
├── cmd
│   └── server
│       └── main.go          # Entry point of the application
├── internal
│   ├── consumer
│   │   └── consumer.go      # Kafka consumer implementation
│   └── producer
│       └── producer.go      # Kafka producer implementation
├── pkg
│   └── kafka
│       └── client.go        # Kafka client wrapper
├── configs
│   └── config.yaml          # Configuration settings
├── scripts
│   └── start.sh             # Script to start the server
├── docker
│   └── docker-compose.yml    # Docker services definition
├── .env                      # Environment variables
├── go.mod                    # Go module file
├── Makefile                  # Build instructions
└── README.md                 # Project documentation
```

## Setup Instructions
1. Clone the repository:
   ```
   git clone <repository-url>
   cd go-kafka-server
   ```

2. Install dependencies:
   ```
   go mod tidy
   ```

3. Configure the application:
   - Update the `configs/config.yaml` file with your Kafka broker addresses and topic names.

4. Start the application:
   - You can run the server using the provided script:
   ```
   ./scripts/start.sh
   ```

## Usage
- The server will start and listen for incoming messages. You can produce messages to the configured topics and consume them using the implemented consumer.

## Contributing
Contributions are welcome! Please open an issue or submit a pull request for any improvements or bug fixes.

## License
This project is licensed under the MIT License.