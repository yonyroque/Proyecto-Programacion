import argparse
import json
import time
import uuid
import pika
import numpy as np
from pathlib import Path

class Producer:
    """Manejador que publica modelo, escenarios y estadísticas.

    Parámetros:
    - rabbit_host, rabbit_port: conexión a RabbitMQ.
    Al inicializar crea/asegura las colas y exchange necesarios.
    """
    def __init__(self, rabbit_host='localhost', rabbit_port=5672):
        self.conn_params = pika.ConnectionParameters(host=rabbit_host, port=rabbit_port)
        self.connection = pika.BlockingConnection(self.conn_params)
        self.channel = self.connection.channel()
        self.channel.queue_declare(queue='model', durable=False)
        self.channel.queue_declare(queue='scenarios', durable=True)
        self.channel.queue_declare(queue='results', durable=True)
        self.channel.exchange_declare(exchange='stats', exchange_type='fanout', durable=False)

    def load_model_file(self, path: str):
        p = Path(path)
        code = p.read_text(encoding='utf-8')
        return code

    def publish_model(self, model_code: str, model_id: str = None):
        if model_id is None:
            model_id = str(uuid.uuid4())
        try:
            self.channel.queue_purge('model')
        except Exception:
            pass
        body = json.dumps({'model_id': model_id, 'code': model_code})
        self.channel.basic_publish(exchange='', routing_key='model', body=body)
        self.publish_stats({'event': 'new_model', 'model_id': model_id})
        return model_id

    def sample_variable(self, spec):
        t, params = spec
        if t == 'normal':
            return float(np.random.normal(loc=params.get('loc', 0.0), scale=params.get('scale', 1.0)))
        if t == 'uniform':
            return float(np.random.uniform(low=params.get('low', 0.0), high=params.get('high', 1.0)))
        if t == 'randint':
            return int(np.random.randint(params.get('low', 0), params.get('high', 10)))
        return None

    def generate_and_publish(self, model_code: str, variables: dict, n=100, interval_s=0.0, ttl_ms=None):
        for i in range(n):
            scenario = {k: self.sample_variable(v) for k, v in variables.items()}
            body = json.dumps({'id': str(uuid.uuid4()), 'scenario': scenario})
            props = None
            if ttl_ms is not None:
                props = pika.BasicProperties(expiration=str(int(ttl_ms)))
            self.channel.basic_publish(exchange='', routing_key='scenarios', body=body, properties=props)
            if i % 10 == 0:
                self.publish_stats({'event': 'progress', 'sent': i+1})
            if interval_s > 0:
                time.sleep(interval_s)
        self.publish_stats({'event': 'done', 'sent': n})

    def publish_stats(self, data: dict):
        self.channel.basic_publish(exchange='stats', routing_key='', body=json.dumps(data))

    def close(self):
        try:
            self.connection.close()
        except Exception:
            pass


def parse_model_code_for_variables(code: str):
    ns = {}
    try:
        exec(code, {}, ns)
    except Exception:
        return {}
    return ns.get('variables', {})


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--rabbit-host', default='localhost')
    parser.add_argument('--rabbit-port', type=int, default=5672)
    parser.add_argument('--model-file', required=True)
    parser.add_argument('--scenarios', type=int, default=100)
    parser.add_argument('--interval', type=float, default=0.0, help='Intervalo entre escenarios (s)')
    parser.add_argument('--ttl-ms', type=int, default=60000, help='TTL de escenarios en ms (time-out delivery)')
    args = parser.parse_args()

    p = Producer(rabbit_host=args.rabbit_host, rabbit_port=args.rabbit_port)
    code = p.load_model_file(args.model_file)
    model_id = p.publish_model(code)
    variables = parse_model_code_for_variables(code)
    if not variables:
        print('Advertencia: no se detectaron `variables` en el modelo; no se generarán escenarios automáticamente')
    else:
        print(f'Generando {args.scenarios} escenarios usando variables: {list(variables.keys())}')
        p.generate_and_publish(code, variables, n=args.scenarios, interval_s=args.interval, ttl_ms=args.ttl_ms)
    p.close()


if __name__ == '__main__':
    main()
