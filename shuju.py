import socket
import threading
import time
import OPi.GPIO as GPIO
import subprocess
import re


def get_cpu_serial():
    try:
        # 使用 grep 和 awk 直接提取 Serial 后面的值，简化命令和后续处理
        result = subprocess.run(['grep', 'Serial', '/proc/cpuinfo'], stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                text=True)

        if result.returncode != 0:
            print("Error executing command:", result.stderr)
            return None

        # 查找包含 "Serial" 的行并提取序列号
        match = re.search(r'Serial\s+:\s+(\w+)', result.stdout)

        if match:
            # 提取 Serial 后面的值，并去掉所有空白字符
            serial_number = match.group(1).strip()
            return serial_number
        else:
            print("Serial number not found.")
            return None

    except Exception as e:
        print("An error occurred:", e)
        return None


class TCPClient:
    def __init__(self, server_ip, server_port):
        self.server_ip = server_ip
        self.server_port = server_port
        self.sock = None
        self.running = False
        self.reconnect_interval = 5  # 重连间隔时间
        self.cpu_serial = get_cpu_serial()
        self.GPIO=GPIO
        self.GPIO.setmode(self.GPIO.BOARD)
        self.pin = 22
        self.PIN_PA0 = 13
        self.PIN_PA3 = 15
        self.GPIO.setup(self.pin, self.GPIO.IN, pull_up_down=self.GPIO.PUD_UP)
        self.GPIO.setup(self.PIN_PA0, GPIO.OUT)
        self.GPIO.setup(self.PIN_PA3, GPIO.OUT)
        self.smoke=None
    def start(self):
        self.running = True
        self.connect_to_server()
        self.send_thread = threading.Thread(target=self.send_data)
        self.receive_thread = threading.Thread(target=self.receive_data)
        self.send_thread.start()
        self.receive_thread.start()
        

    def stop(self):
        self.running = False
        if self.sock:
            self.sock.close()
        self.send_thread.join()
        self.receive_thread.join()

    def connect_to_server(self):
        while self.running:
            try:
                self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                self.sock.connect((self.server_ip, self.server_port))
                print("已连接到服务器")
                self.GPIO.output(self.PIN_PA0,0)
                time.sleep(0.5)
                self.GPIO.output(self.PIN_PA3,1)
                break
            except socket.error as e:
                print(f"连接失败: {e}. 将在 {self.reconnect_interval} 秒后重试...")
                self.GPIO.output(self.PIN_PA3,0)
                time.sleep(0.5)
                self.GPIO.output(self.PIN_PA0,1)
                time.sleep(1)
                self.GPIO.output(self.PIN_PA0,0)
                time.sleep(1)
                self.GPIO.output(self.PIN_PA0,1)
                time.sleep(1)
                self.GPIO.output(self.PIN_PA0,0)
                time.sleep(1)
                #time.sleep(self.reconnect_interval)

    def send_data(self):
        while self.running:
            try:
                if self.sock:

                    self.smoke = str(self.GPIO.input(self.pin))
                    print(f"烟传值为{self.smoke}")


                    if self.cpu_serial and len(self.cpu_serial)==16:
                        pass
                    else:
                        self.cpu_serial="0000000000000000"
                    #print(f"id号为{self.cpu_serial}")
                    if self.smoke == "0":
                        message = "0x9e"+self.cpu_serial+"11"
                    elif self.smoke == "1":
                        message = "0x9e" + self.cpu_serial + "01"
                    else:
                        message = "0x9e"+self.cpu_serial+"00"
                    self.sock.sendall(message.encode('utf-8'))
                    print(f"已发送: {message}")
                time.sleep(3)
            except socket.error as e:
                print(f"发送错误: {e}. 正在重新连接...")
                self.connect_to_server()

    def receive_data(self):
        while self.running:
            try:
                if self.sock:
                    data = self.sock.recv(1024)
                    if data:
                        #print(f"已接收: {data.decode('utf-8')}")
                        pass
                    else:
                        print("服务器关闭了连接. 正在重新连接...")
                        self.connect_to_server()
            except socket.error as e:
                print(f"接收错误: {e}. 正在重新连接...")
                self.connect_to_server()

# 示例使用
if __name__ == "__main__":
    #server_ip = '192.168.0.22'
    #server_port = 8086
    server_ip = '23.84.213.248'
    server_port = 8089

    client = TCPClient(server_ip, server_port)
    client.start()

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        client.stop()
