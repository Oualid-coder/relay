// Package adapters groups the implementations of the app ports. One
// sub-package per technology:
//
//	dynamodb    OTPStore on Amazon DynamoDB
//	sqs         MessageQueue on Amazon SQS
//	fakesender  ChannelSender that only logs
//	grpc        inbound gRPC + REST gateway
//	system      Clock, CodeGenerator and IDGenerator on the standard library
//
// Planned adapters plug into the same ports without touching the domain or
// the use cases: pubsub (MessageQueue on Google Cloud Pub/Sub), lambda
// (inbound SQS-triggered function) and real providers (ChannelSender per
// vendor, one package each).
package adapters
