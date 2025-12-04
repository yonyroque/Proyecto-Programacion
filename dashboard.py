import threading
import json
import pika
from flask import Flask, send_from_directory
from flask_socketio import SocketIO


app = Flask(__name__, static_folder='dashboard_static')
socketio = SocketIO(app, async_mode='threading')


@app.route('/')
def index():
    return send_from_directory('dashboard_static', 'index.html')


class RabbitListener(threading.Thread):
    def __init__(self, rabbit_host='localhost', rabbit_port=5672, rabbit_user=None, rabbit_pass=None):
        super().__init__(daemon=True)
        if rabbit_user and rabbit_pass:
            creds = pika.PlainCredentials(rabbit_user, rabbit_pass)
            self.conn_params = pika.ConnectionParameters(host=rabbit_host, port=rabbit_port, credentials=creds)
        else:
            self.conn_params = pika.ConnectionParameters(host=rabbit_host, port=rabbit_port)
        self.connection = pika.BlockingConnection(self.conn_params)
        self.channel = self.connection.channel()
        self.channel.queue_declare(queue='results', durable=True)
        self.channel.exchange_declare(exchange='stats', exchange_type='fanout', durable=False)
        self.stats_queue = self.channel.queue_declare(queue='', exclusive=True).method.queue
        self.channel.queue_bind(exchange='stats', queue=self.stats_queue)
        print(f'[dashboard] stats temporary queue created: {self.stats_queue}')

    def run(self):
        def on_result(ch, method, properties, body):
            try:
                data = json.loads(body)
            except Exception:
                data = {'raw': body.decode(errors='ignore')}
            socketio.emit('result', data)
            ch.basic_ack(delivery_tag=method.delivery_tag)

        def on_stat(ch, method, properties, body):
            try:
                data = json.loads(body)
            except Exception:
                data = {'raw': body.decode(errors='ignore')}
            print(f'[dashboard] stat received: {data}')
            try:
                socketio.emit('stat', data)
            except Exception as e:
                print('[dashboard] error emitting stat to socketio:', e)
        t = threading.Thread(target=self.consume_results, args=(on_result,), daemon=True)
        t.start()
        print('[dashboard] started results consumer thread')

        try:
            for method_frame, properties, body in self.channel.consume(self.stats_queue, inactivity_timeout=1):
                if body is None:
                    continue
                on_stat(None, method_frame, properties, body)
        except Exception as e:
            print('[dashboard] exception in stats consume loop:', e)
            import traceback
            traceback.print_exc()

    def consume_results(self, callback):
        conn = pika.BlockingConnection(self.conn_params)
        ch = conn.channel()
        ch.queue_declare(queue='results', durable=True)
        try:
            for method, properties, body in ch.consume('results', inactivity_timeout=1):
                if body is None:
                    continue
                try:
                    print('[dashboard] result message received from queue')
                    class M: pass
                    m = M(); m.delivery_tag = method.delivery_tag if method else None
                    callback(ch, m, None, body)
                except Exception as e:
                    print('[dashboard] error handling result message:', e)
        except Exception as e:
            print('[dashboard] exception in results consume loop:', e)
            import traceback
            traceback.print_exc()


def start_listener(rabbit_host='localhost', rabbit_port=5672, rabbit_user=None, rabbit_pass=None):
    l = RabbitListener(rabbit_host, rabbit_port, rabbit_user, rabbit_pass)
    l.start()
    return l


if __name__ == '__main__':
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument('--rabbit-host', default='localhost')
    parser.add_argument('--rabbit-port', type=int, default=5672)
    parser.add_argument('--rabbit-user', default=None, help='RabbitMQ username')
    parser.add_argument('--rabbit-pass', default=None, help='RabbitMQ password')
    args = parser.parse_args()

    start_listener(args.rabbit_host, args.rabbit_port, args.rabbit_user, args.rabbit_pass)
    socketio.run(app, host='0.0.0.0', port=5000)
