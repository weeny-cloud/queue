module github.com/weeny-cloud/queue/bench

go 1.25

require (
	github.com/aws/aws-sdk-go-v2 v1.48.2
	github.com/aws/aws-sdk-go-v2/credentials v1.21.5
	github.com/aws/aws-sdk-go-v2/service/sqs v1.53.2
	github.com/rabbitmq/amqp091-go v1.17.0
)

require (
	github.com/aws/aws-sdk-go-v2/internal/configsources v1.5.14 // indirect
	github.com/aws/aws-sdk-go-v2/internal/endpoints/v2 v2.8.14 // indirect
	github.com/aws/smithy-go v1.28.11 // indirect
	github.com/weeny-cloud/queue/worker v0.0.0
)

replace github.com/weeny-cloud/queue/worker => ../worker
