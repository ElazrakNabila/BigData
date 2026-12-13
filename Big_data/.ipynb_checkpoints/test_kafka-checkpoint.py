from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="100.90.165.15:9092"
)

producer.send("qualite_eau", b"Hello depuis Etudiant 2")
producer.flush()

print("Message sent!")
producer.close()