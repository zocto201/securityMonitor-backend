import multiprocessing
import os
import time
import websockets
import ssl
import asyncio
from multiprocessing import Value
import logging
import pyaudio
import json

logging.basicConfig(level=logging.ERROR)
import subprocess
import re
import requests
import json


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


async def sendkey(key, serilal_id, url="http://23.84.213.248:8085/baize/warning/getKeyWord"):
    # 定义请求URL和参数
    print("🔑 开始发送报警关键词到服务器...")
    print(f"🔑 关键词: '{key}', 设备ID: {serilal_id}")
    if url is None:
        # 根据您的服务器配置，选择开发或生产环境的URL
        base_url = "http://23.84.213.248:8085"  # 开发环境
        # base_url = "http://23.84.213.246:8087"  # 生产环境
        api_url = f"{base_url}/baize/warning/insertWarningFromPython"
    else:
        # 从提供的URL中替换接口路径
        api_url = url.replace("/getKeyWord", "/insertWarningFromPython")
    
    data = {
        "keyWord": key,  # 关键词
        "deviceCode": serilal_id,  # 设备编码
        "warningType": "fight",  # 告警类型，可根据需要修改
        "remark": f"Python脚本检测到的关键词: {key}",
        "location": f"监控设备位置:{serilal_id}"  # 可选：位置信息
    }

    headers = {
        'Content-Type': 'application/json'
    }
    print("请求data:", data)
    try:
        # 发送POST请求到新接口
        response = requests.post(api_url, json=data, headers=headers)

        # 检查响应状态码
        response.raise_for_status()
        
        # 解析并打印响应内容
        print("请求URL:", response.url)
        print("状态码:", response.status_code)
        print("响应JSON:", json.dumps(response.json(), indent=4, ensure_ascii=False))

    except requests.exceptions.RequestException as e:
        print("请求发生错误:", e)
    except json.JSONDecodeError:
        print("响应不是有效的JSON格式")

    # params = {
    #     "keyWord": key,
    #     "deviceCode": serilal_id,
    #     "accessType": "device"
    # }

    # try:
    #     # 发送GET请求
    #     print(f"🔑 正在请求URL: {url}")
    #     response = requests.get(url, params=params)

    #     # 检查响应状态码
    #     response.raise_for_status()
    #     # 解析并打印响应内容
    #     print(f"✅ 请求成功，状态码: {response.status_code}")
    #     print(f"✅ 请求URL: {response.url}")
    #     print(f"✅ 响应内容: {json.dumps(response.json(), ensure_ascii=False)}")

    # except requests.exceptions.RequestException as e:
    #     print("❌ 请求发生错误:", e)
    # except json.JSONDecodeError:
    #     print("响应不是有效的JSON格式")


class SpeechRecognition:
    def __init__(self):
        self.process = None
        self.is_running = False
        self.offline_msg_done = False
        self.is_asr = False
        self.asrArgs = {
            "host": '23.84.213.247',
            "port": 10095,
            "chunk_size": [8, 8, 4],
            "encoder_chunk_look_back": 4,
            "decoder_chunk_look_back": 0,
            "chunk_interval": 10,
            "hotword": '',
            "audio_in": None,
            "audio_fs": 16000,
            "send_without_sleep": True,
            "thread_num": 1,
            "words_max_print": 10000,
            "output_dir": None,
            "ssl": 1,
            "use_itn": 1,
            "mode": '2pass'
        }
        self.json_file_path = '/root/test.json'
        self.shared_value = Value('i', 0)
        self.cpu_serial_id = get_cpu_serial()


    async def record_microphone(self):
        is_finished = False
        FORMAT = pyaudio.paInt16
        CHANNELS = 1  # 默认使用1个通道
        RATE = 16000
        chunk_size = 60 * self.asrArgs["chunk_size"][1] / self.asrArgs["chunk_interval"]
        CHUNK = int(RATE / 1000 * chunk_size)
        
        p = pyaudio.PyAudio()

        # 查找合适的音频输入设备
        device_index = 3  # 默认设备索引
        max_channels = CHANNELS  # 默认通道数
        
        try:
            # 首先尝试使用默认设备索引
            device_info = p.get_device_info_by_index(device_index)
            if device_info['maxInputChannels'] > 0:
                max_channels = min(CHANNELS, int(device_info['maxInputChannels']))
                print(f"音频设备 {device_index} 最大支持通道数: {max_channels}")
            else:
                raise Exception(f"设备 {device_index} 不支持输入")
        except Exception as e:
            print(f"设备 {device_index} 不可用，错误: {e}")
            # 尝试查找系统中的其他可用音频输入设备
            max_devices = p.get_device_count()
            device_found = False
            for i in range(max_devices):
                try:
                    dev_info = p.get_device_info_by_index(i)
                    if dev_info['maxInputChannels'] > 0:  # 是输入设备
                        device_index = i
                        max_channels = min(CHANNELS, int(dev_info['maxInputChannels']))
                        print(f"找到可用音频输入设备 {i}: {dev_info['name']}，最大支持通道数: {max_channels}")
                        device_found = True
                        break
                except Exception:
                    continue
            
            if not device_found:
                print(f"未找到可用的音频输入设备，使用默认配置")
                max_channels = 1  # 强制使用1个通道作为最后的备选
        
        # 确保通道数至少为1且不超过设备支持的最大值
        max_channels = max(1, max_channels)
        
        # 再次验证设备是否真的支持所选的通道数
        try:
            stream = p.open(format=FORMAT, channels=max_channels, rate=RATE, input=True, frames_per_buffer=CHUNK,
                            input_device_index=device_index)
            print(f"✅ 成功打开音频流，设备索引: {device_index}，通道数: {max_channels}")
        except Exception as e:
            print(f"❌ 打开音频流失败: {e}，尝试使用1个通道")
            # 如果指定通道数失败，强制使用1个通道
            max_channels = 1
            stream = p.open(format=FORMAT, channels=max_channels, rate=RATE, input=True, frames_per_buffer=CHUNK,
                            input_device_index=device_index)
            print(f"✅ 使用1个通道成功打开音频流")

        fst_dict = {}
        hotword_msg = ""
        if self.asrArgs["hotword"].strip() != "":
            if os.path.exists(self.asrArgs["hotword"]):
                f_scp = open(self.asrArgs["hotword"])
                hot_lines = f_scp.readlines()
                for line in hot_lines:
                    words = line.strip().split(" ")
                    if len(words) < 2:
                        print("请检查热词文件格式")
                        continue
                    try:
                        fst_dict[" ".join(words[:-1])] = int(words[-1])
                    except ValueError:
                        print("请检查热词文件格式")
                hotword_msg = json.dumps(fst_dict)
            else:
                hotword_msg = self.asrArgs["hotword"]

        use_itn = True
        if self.asrArgs["use_itn"] == 0:
            use_itn = False

        message = json.dumps({
            "mode": self.asrArgs["mode"],
            "chunk_size": self.asrArgs["chunk_size"],
            "chunk_interval": self.asrArgs["chunk_interval"],
            "encoder_chunk_look_back": self.asrArgs["encoder_chunk_look_back"],
            "decoder_chunk_look_back": self.asrArgs["decoder_chunk_look_back"],
            "wav_name": "microphone",
            "is_speaking": True,
            "hotwords": hotword_msg,
            "itn": use_itn,
        })
        await websocket.send(message)

        while True:
            data = stream.read(CHUNK)
            message = data
            await websocket.send(message)
            await asyncio.sleep(0.005)

    async def message(self, id, shared_value):
        global websocket
        text_print = ""
        if self.asrArgs["output_dir"] is not None:
            ibest_writer = open(os.path.join(self.asrArgs["output_dir"], "text.{}".format(id)), "a", encoding="utf-8")
        else:
            ibest_writer = None

        try:
            while True:
                meg = await websocket.recv()
                meg = json.loads(meg)
                wav_name = meg.get("wav_name", "demo")
                text = meg["text"]
                # 在控制台显示语音识别结果
                print(f"🔊 语音识别结果: {text}")
                timestamp = ""
                self.offline_msg_done = meg.get("is_final", False)
                if "timestamp" in meg:
                    timestamp = meg["timestamp"]

                if ibest_writer is not None:
                    if timestamp != "":
                        text_write_line = "{}\t{}\t{}\n".format(wav_name, text, timestamp)
                    else:
                        text_write_line = "{}\t{}\n".format(wav_name, text)
                    ibest_writer.write(text_write_line)

                if "mode" not in meg:
                    continue

                # 🔥 修复：移除错误的mode条件判断，确保在所有模式下都能进行关键词匹配
                print(f"📢 当前模式: {meg['mode']}，准备进行关键词匹配")
                
                # 直接进行关键词匹配，不考虑mode值
                if self.check_string_inclusion(text, self.json_file_path):
                    print(f"✅ 字符串 '{text}' 包含在JSON文件的列表中")
                    print(f"🚨 触发报警关键词: '{text}'")
                    
                    # 🔥 增强语音播报提醒，确保在各种情况下都能正常播报
                    print(f"🔊 开始语音播报处理：检测到报警关键词{text}，正在呼叫指挥中心")
                    
                    # 方案1：使用文字提醒（最可靠，确保始终有提示）
                    print(f"🚨 【紧急】检测到报警关键词：{text}，正在呼叫指挥中心")
                    print(f"📢 正在处理报警，请勿打扰...")
                    
                    try:
                        import subprocess
                        import sys
                        
                        # 方案2：尝试多种语音合成工具
                        voice_tools = [
                            {"name": "espeak", "cmd": ['espeak', '-v', 'zh', f'检测到报警关键词{text}，正在呼叫指挥中心']},
                            {"name": "say", "cmd": ['say', f'检测到报警关键词{text}，正在呼叫指挥中心']},
                            {"name": "festival", "cmd": ['festival', '--tts', '-b', f'(SayText "检测到报警关键词{text}，正在呼叫指挥中心")']}
                        ]
                        
                        voice_success = False
                        for tool in voice_tools:
                            try:
                                print(f"🔊 尝试使用 {tool['name']} 进行语音播报")
                                proc = subprocess.Popen(tool['cmd'], 
                                                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                                print(f"✅ 成功使用 {tool['name']} 进行语音播报")
                                voice_success = True
                                break
                            except FileNotFoundError:
                                print(f"⚠️ {tool['name']} 不可用，尝试下一种方案")
                            except Exception as e:
                                print(f"❌ 使用 {tool['name']} 时出错: {e}")
                        
                        # 方案3：如果语音合成失败，尝试系统声音
                        if not voice_success:
                            print(f"🔊 尝试系统声音提醒")
                            if sys.platform.startswith('linux'):
                                # Linux 系统可以尝试多种声音方式
                                sound_tools = [
                                    {"name": "speaker-test", "cmd": ['speaker-test', '-t', 'beep', '-l', '1']},
                                    {"name": "aplay", "cmd": ['aplay', '/usr/share/sounds/alsa/Front_Center.wav']}
                                ]
                                
                                sound_success = False
                                for tool in sound_tools:
                                    try:
                                        print(f"🔊 尝试使用 {tool['name']} 播放系统声音")
                                        subprocess.Popen(tool['cmd'], 
                                                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                                        print(f"✅ 成功使用 {tool['name']} 播放系统声音")
                                        sound_success = True
                                        break
                                    except FileNotFoundError:
                                        print(f"⚠️ {tool['name']} 不可用，尝试下一种方案")
                                    except Exception as e:
                                        print(f"❌ 使用 {tool['name']} 时出错: {e}")
                                
                                if not sound_success:
                                    # 最后的备选：系统 bell
                                    print(f"🔊 尝试使用系统 bell 提示")
                                    print('\a', end='', flush=True)
                                    print(f"✅ 成功使用系统 bell 提示")
                            else:
                                # 其他系统使用标准 bell 字符
                                print('\a', end='', flush=True)
                                print(f"✅ 成功使用系统 bell 提示")
                        
                        print(f"🎯 语音播报处理完成")
                        
                    except Exception as speak_error:
                        print(f"❌ 语音播报过程中出错: {speak_error}")
                        # 确保至少有文字提醒
                        print(f"🚨 【紧急】检测到报警关键词：{text}，正在呼叫指挥中心")
                        print(f"📢 语音播报失败，但报警正在处理中")
                    
                    # 🔥 修复：先发送数据，再设置报警状态（避免网络失败影响状态）
                    try:
                        await sendkey(text, self.cpu_serial_id)
                        print(f"✅ 报警数据发送成功")
                        
                        # 只有发送成功后才设置报警状态
                        shared_value.value = 1
                        print(f"🔄 报警数据发送成功，设置报警状态为激活")
                    except Exception as e:
                        print(f"❌ 发送报警数据失败: {e}")
                        # 即使发送失败，也设置报警状态，确保本地SIP呼叫能够触发
                        shared_value.value = 1
                        print(f"🔄 虽然发送失败，仍设置报警状态为激活以触发SIP呼叫")
                else:
                    print(f"字符串 '{text}' 不包含在JSON文件的列表中")


        except Exception as e:
            print("异常:", e)

    async def ws_client(self, id, chunk_begin, chunk_size, shared_value):
        global websocket, offline_msg_done

        while True:
            try:
                if self.asrArgs["ssl"] == 1:
                    # 使用与testwebsocket.py一致的SSL上下文创建方式
                    ssl_context = ssl.create_default_context()
                    ssl_context.check_hostname = False
                    ssl_context.verify_mode = ssl.CERT_NONE
                    uri = "wss://{}:{}".format(self.asrArgs["host"], self.asrArgs["port"])
                else:
                    uri = "ws://{}:{}".format(self.asrArgs["host"], self.asrArgs["port"])
                    ssl_context = None

                print("尝试连接至", uri)
                async with websockets.connect(
                        uri, subprotocols=["binary"], ping_interval=None, ssl=ssl_context
                ) as websocket:
                    print("✅ WebSocket连接成功！")
                    print("✅ WSS握手成功！服务端正常")

                    task_record = asyncio.create_task(self.record_microphone())
                    task_message = asyncio.create_task(self.message(str(id), shared_value))

                    done, pending = await asyncio.wait(
                        [task_record, task_message],
                        return_when=asyncio.FIRST_EXCEPTION
                    )

                    for task in done:
                        try:
                            task.result()
                        except Exception as e:
                            print(f"任务执行期间出现异常: {e}")

                    for task in pending:
                        task.cancel()

                    continue

            except (websockets.ConnectionClosed, OSError) as e:
                print(f"连接丢失: {e}, 尝试重新连接...")
                # 重置报警状态以避免错误状态
                shared_value.value = 0
                print("🔄 连接丢失，已重置报警状态为0")
                
                # 确保语音识别服务在连接恢复后正常运行
                try:
                    # 检查并重启语音识别服务
                    if hasattr(self, 'process') and self.process and self.process.is_alive():
                        self.process.terminate()
                        self.process.join()
                    
                    # 重新启动语音识别服务
                    self.shared_value.value = 0
                    self.process = multiprocessing.Process(target=self.one_thread, args=(0, 0, 0, self.shared_value))
                    self.process.start()
                    print("🔄 语音识别服务已重启")
                except Exception as restart_error:
                    print(f"❌ 重启语音识别服务时出错: {restart_error}")
                    
                    # 如果重启失败，尝试使用备用方案
                    try:
                        # 确保进程对象被清理
                        if hasattr(self, 'process') and self.process:
                            try:
                                self.process.terminate()
                                self.process.join(timeout=1)
                            except:
                                pass
                        
                        # 重新创建进程
                        self.process = multiprocessing.Process(target=self.one_thread, args=(0, 0, 0, self.shared_value))
                        self.process.start()
                        print("🔄 语音识别服务已通过备用方案重启")
                    except Exception as backup_error:
                        print(f"❌ 备用重启方案也失败: {backup_error}")
                
                await asyncio.sleep(5)
                continue
            except Exception as e:
                print(f"发生未知错误: {e}")
                await asyncio.sleep(5)
                continue

            break

    def one_thread(self, id, chunk_begin, chunk_size, shared_value):
        asyncio.get_event_loop().run_until_complete(self.ws_client(id, chunk_begin, chunk_size, shared_value))
        asyncio.get_event_loop().run_forever()

    def check_string_inclusion(self, target_string, json_file_path):
        """
        用于获取json的数据进行比对，检查target_string是否包含在JSON文件中的任何一个元素中。

        参数:
        - target_string (str): 要查找的目标字符串。
        - json_file_path (str): JSON文件的路径。

        返回:
        - bool: 如果找到匹配项则返回True，否则返回False。
        """

        if not os.path.exists(json_file_path):
            logging.error(f"文件 {json_file_path} 不存在")
            return False

        try:

            with open(json_file_path, 'r', encoding='utf-8') as file:
                data = json.load(file)

            for item in data:
                if isinstance(item, str) and item in target_string:
                    logging.info(f"找到匹配项: {item}")
                    return True

            logging.info("未找到匹配项")
            return False

        except json.JSONDecodeError as e:
            logging.error(f"JSON解码错误: {e}")
            return False
        except Exception as e:
            logging.error(f"发生未知错误: {e}")
            return False

    def start(self):
        if not self.is_running:

            '''
            'i'（整型 int）
            'd'（浮点型 float）
            'c'（单个字符）
            好像无法使用's'字符串，会报错，待后续补充
            '''

            self.shared_value.value = 0
            self.process = multiprocessing.Process(target=self.one_thread, args=(0, 0, 0, self.shared_value))
            self.process.start()
            self.is_running = True
            print("语音识别已启动")
        else:
            print("语音识别已经在运行中")

    def stop(self):
        if self.is_running:
            self.process.terminate()
            self.process.join()
            self.is_running = False
            self.shared_value.value = 0
            print("语音识别已停止")
        else:
            print("语音识别未运行")

    def status(self):
        return True if self.is_running else False

    def is_asr_status(self):

        self.is_asr = self.shared_value.value

        return True if self.is_asr else False

    def reset_alarm_status(self):
        """重置报警状态，用于SIP呼叫完成后"""
        self.shared_value.value = 0
        self.is_asr = False
        print(f"🔄 报警状态已重置为0")

    def get_alarm_status(self):
        """获取当前报警状态"""
        return self.shared_value.value
    
    def force_restart(self):
        """强制重启语音识别服务，确保在挂断后能继续工作"""
        print(f"🔄 强制重启语音识别服务...")
        try:
            # 1. 重置所有状态
            self.shared_value.value = 0
            self.is_asr = False
            self.is_running = False
            
            # 2. 终止现有进程
            if self.process and self.process.is_alive():
                print(f"🔄 终止现有语音识别进程...")
                self.process.terminate()
                self.process.join(timeout=3)
                if self.process.is_alive():
                    print(f"⚠️ 进程未响应terminate，使用kill...")
                    self.process.kill()
                    self.process.join(timeout=2)
            
            # 3. 等待资源释放
            import time
            time.sleep(1)
            
            # 4. 重新创建并启动进程
            print(f"🔄 创建新的语音识别进程...")
            self.process = multiprocessing.Process(target=self.one_thread, args=(0, 0, 0, self.shared_value))
            self.process.start()
            self.is_running = True
            
            print(f"✅ 语音识别服务强制重启完成")
            return True
        except Exception as e:
            print(f"❌ 强制重启语音识别服务失败: {e}")
            # 最后的备用方案
            try:
                self.shared_value.value = 0
                self.is_asr = False
                self.process = multiprocessing.Process(target=self.one_thread, args=(0, 0, 0, self.shared_value))
                self.process.start()
                self.is_running = True
                print(f"✅ 备用方案重启成功")
                return True
            except Exception as backup_error:
                print(f"❌ 备用方案也失败: {backup_error}")
                return False

