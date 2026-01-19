#!/usr/bin/env python3
import socket
import ssl
import base64
import hashlib

def test_wss_connection():
    # 配置信息（替换为你的实际地址）
    HOST = "23.84.213.247"
    PORT = 10095

    # 1. 创建基础TCP socket
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(10)  # 内网超时设为10秒
    print(f"正在连接 TCP {HOST}:{PORT}...")
    
    try:
        # 2. 建立TCP连接
        sock.connect((HOST, PORT))
        print("✅ TCP连接成功！")

        # 3. 包装为SSL socket（跳过证书验证，适配内网自签名）
        context = ssl.create_default_context()
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
        ssl_sock = context.wrap_socket(sock, server_hostname=HOST)
        print("✅ SSL握手成功！")

        # 4. 构造WS握手请求（标准WSS握手格式）
        ws_key = base64.b64encode(b"dGhlIHNhbXBsZSBub25jZQ==").decode()
        handshake_request = (
            f"GET / HTTP/1.1\r\n"
            f"Host: {HOST}:{PORT}\r\n"
            f"Upgrade: websocket\r\n"
            f"Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {ws_key}\r\n"
            f"Sec-WebSocket-Version: 13\r\n\r\n"
        )

        # 5. 发送握手请求
        ssl_sock.send(handshake_request.encode())
        print("✅ 已发送WSS握手请求")

        # 6. 接收服务端响应
        response = ssl_sock.recv(4096).decode()
        print("📥 服务端响应：")
        print(response)

        # 7. 验证握手是否成功
        if "101 Switching Protocols" in response and "Upgrade: websocket" in response:
            print("🎉 WSS握手成功！服务端正常")
        else:
            print("❌ WSS握手失败：服务端未返回正确响应")

    except socket.timeout:
        print("❌ 连接超时：TCP/WSS连接超过10秒未响应")
    except ConnectionRefusedError:
        print("❌ 连接被拒绝：服务端端口未开放或进程未运行")
    except ssl.SSLError as e:
        print(f"❌ SSL握手失败：{e}（可能是TLS版本不兼容）")
    except Exception as e:
        print(f"❌ 未知错误：{e}")
    finally:
        # 关闭连接
        try:
            ssl_sock.close()
        except:
            sock.close()

if __name__ == "__main__":
    test_wss_connection()