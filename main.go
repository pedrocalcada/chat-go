package main

import (
	"bufio"
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
)

const (
	envRequestQueueURL  = "https://sqs.us-east-1.amazonaws.com/339713071347/teste"
	envResponseQueueURL = "https://sqs.us-east-1.amazonaws.com/339713071347/teste-saida"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	requestQueueURL := "https://sqs.us-east-1.amazonaws.com/339713071347/teste"
	responseQueueURL := "https://sqs.us-east-1.amazonaws.com/339713071347/teste-saida"

	if requestQueueURL == "" || responseQueueURL == "" {
		log.Fatalf("As variáveis de ambiente %s e %s precisam estar configuradas com as URLs das filas SQS.",
			envRequestQueueURL, envResponseQueueURL)
	}

	awsCfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		log.Fatalf("erro ao carregar configuração AWS: %v", err)
	}

	sqsClient := sqs.NewFromConfig(awsCfg)

	// Goroutine para ficar ouvindo a fila de respostas
	go func() {
		if err := listenResponses(ctx, sqsClient, responseQueueURL); err != nil {
			log.Printf("erro ao ouvir fila de respostas: %v", err)
		}
	}()

	fmt.Println("Chat iniciado.")
	fmt.Println("Digite sua mensagem e pressione ENTER. Para sair, digite 'quit' ou 'exit'.")

	reader := bufio.NewScanner(os.Stdin)
	for {
		fmt.Print("> ")
		if !reader.Scan() {
			// EOF ou erro
			break
		}

		text := strings.TrimSpace(reader.Text())
		if text == "" {
			continue
		}
		if strings.EqualFold(text, "quit") || strings.EqualFold(text, "exit") {
			fmt.Println("Encerrando chat...")
			break
		}

		messaage := "{\"id_cliente\": \"38f3a5e6-656c-45d2-8588-43a48d3740af\",\"mensagem\": \"" + text + "\"}"

		if err := sendMessage(ctx, sqsClient, requestQueueURL, messaage); err != nil {
			log.Printf("erro ao enviar mensagem para SQS: %v", err)
		}
	}

	cancel()
	// pequena espera para goroutine de leitura finalizar
	time.Sleep(500 * time.Millisecond)
}

func sendMessage(ctx context.Context, client *sqs.Client, queueURL, message string) error {
	_, err := client.SendMessage(ctx, &sqs.SendMessageInput{
		QueueUrl:    &queueURL,
		MessageBody: &message,
	})
	return err
}

func listenResponses(ctx context.Context, client *sqs.Client, queueURL string) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		default:
		}

		output, err := client.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
			QueueUrl:            &queueURL,
			MaxNumberOfMessages: 5,
			WaitTimeSeconds:     20, // long polling
			VisibilityTimeout:   30,
		})
		if err != nil {
			// Erro transitório: loga e tenta de novo após um pequeno backoff
			log.Printf("erro ao receber mensagens da fila de respostas: %v", err)
			time.Sleep(2 * time.Second)
			continue
		}

		if len(output.Messages) == 0 {
			continue
		}

		for _, msg := range output.Messages {
			if msg.Body != nil {
				fmt.Printf("\n< %s\n> ", *msg.Body)
			}

			// Deleta a mensagem após processar
			if msg.ReceiptHandle != nil {
				_, delErr := client.DeleteMessage(ctx, &sqs.DeleteMessageInput{
					QueueUrl:      &queueURL,
					ReceiptHandle: msg.ReceiptHandle,
				})
				if delErr != nil {
					log.Printf("erro ao deletar mensagem processada: %v", delErr)
				}
			}
		}
	}
}
