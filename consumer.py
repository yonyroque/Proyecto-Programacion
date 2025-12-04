import argparse
import json
import time
import pika

class Consumer:
    def __init__(self, rabbit_host='localhost', rabbit_port=5672, consumer_id='c1'):
        self.consumer_id = consumer_id
        self.conn_params = pika.ConnectionParameters(host=rabbit_host, port=rabbit_port)
        self.connection = pika.BlockingConnection(self.conn_params)
        self.channel = self.connection.channel()
        self.channel.queue_declare(queue='model', durable=False)
        self.channel.queue_declare(queue='scenarios', durable=True)
        self.channel.queue_declare(queue='results', durable=True)
        self.channel.exchange_declare(exchange='stats', exchange_type='fanout', durable=False)
        self.model_fn = None

    def get_model_once(self):
        print('Buscando modelo en la cola `model`...')
        while True:
            method_frame, header_frame, body = self.channel.basic_get('model', auto_ack=True)
            if body:
                try:
                    payload = json.loads(body)
                    code = payload.get('code', '')
                    ns = {}
                    exec(code, ns)
                    if 'model' in ns and callable(ns['model']):
                        self.model_fn = ns['model']
                        print('Modelo cargado por el consumidor', self.consumer_id)
                        self.publish_stats({'event': 'model_loaded', 'consumer': self.consumer_id, 'model_id': payload.get('model_id')})
                        return
                except Exception as e:
                    print('Error ejecutando modelo:', e)
            time.sleep(1)

    def on_scenario(self, ch, method, properties, body):
        try:
            payload = json.loads(body)
            scenario = payload.get('scenario', {})
            result = None
            if self.model_fn:
                try:
                    result = self.model_fn(scenario)
                except Exception as e:
                    result = {'error': str(e)}
            out = {'consumer': self.consumer_id, 'scenario_id': payload.get('id'), 'result': result}
            self.channel.basic_publish(exchange='', routing_key='results', body=json.dumps(out))
            self.publish_stats({'event': 'task_done', 'consumer': self.consumer_id})
            ch.basic_ack(delivery_tag=method.delivery_tag)
        except Exception as e:
            print('Error procesando escenario:', e)
            ch.basic_ack(delivery_tag=method.delivery_tag)

    def start_consuming(self):
        self.channel.basic_qos(prefetch_count=1)
        self.channel.basic_consume(queue='scenarios', on_message_callback=self.on_scenario)
        print('Comenzando a consumir escenarios...')
        try:
            self.channel.start_consuming()
        except KeyboardInterrupt:
            self.channel.stop_consuming()

    def publish_stats(self, data: dict):
        """Enviar un evento simple al exchange `stats` (fanout)."""
        self.channel.basic_publish(exchange='stats', routing_key='', body=json.dumps(data))

    def close(self):
        try:
            self.connection.close()
        except Exception:
            pass


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--rabbit-host', default='localhost')
    parser.add_argument('--rabbit-port', type=int, default=5672)
    parser.add_argument('--consumer-id', default='c1')
    args = parser.parse_args()

    c = Consumer(rabbit_host=args.rabbit_host, rabbit_port=args.rabbit_port, consumer_id=args.consumer_id)
    c.get_model_once()
    try:
        c.start_consuming()
    finally:
        c.close()


if __name__ == '__main__':
    main()
