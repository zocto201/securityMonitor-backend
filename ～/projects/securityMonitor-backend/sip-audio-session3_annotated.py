

import atexit  
import glob  
import os  
import platform  
import select  
import shutil  
import signal  
import re  
import sys  
import termios  
import uuid  
import subprocess  
import requests  # 用于发送HTTP请求
import json     # 用于JSON数据处理

from SpeechRecognition import SpeechRecognition

from datetime import datetime  
from eventlib import api  
from itertools import chain  
from optparse import OptionParser  
from threading import Thread  
from time import sleep  
from lxml import html  

from application import log  
from application.notification import NotificationCenter, NotificationData  
from application.python import Null  
from application.process import process  
from application.python.queue import EventQueue  
from application.system import makedirs  

from gnutls.errors import GNUTLSError  
from gnutls.crypto import X509Certificate, X509PrivateKey  

from twisted.internet import reactor  

from pathlib import Path  
from sipsimple.account import Account, AccountManager, BonjourAccount  
from sipsimple.audio import WavePlayer  
from sipsimple.application import SIPApplication  
from sipsimple.configuration import ConfigurationError  
from sipsimple.configuration.settings import SIPSimpleSettings  
from sipsimple.core import Engine, SIPCoreError, SIPURI, ToHeader, Header, CORE_REVISION, PJ_VERSION, PJ_SVN_REVISION  
from sipsimple import __version__ as version  
from sipsimple.lookup import DNSLookup  
from sipsimple.session import Session  
from sipsimple.streams import MediaStreamRegistry  
from sipsimple.storage import FileStorage  

from sipclient.configuration import config_directory  
from sipclient.configuration.account import AccountExtension, BonjourAccountExtension  
from sipclient.configuration.datatypes import ResourcePath  
from sipclient.configuration.settings import SIPSimpleSettingsExtension  
from sipclient.log import Logger  
from sipclient.system import IPAddressMonitor, copy_default_certificates  

class BonjourNeighbour(object):  
    def __init__(self, neighbour, uri, display_name, host):  
        self.display_name = display_name  
        self.host = host  
        self.neighbour = neighbour  
        self.uri = uri  

class InputThread(Thread):  
    def __init__(self, application=None):  
        Thread.__init__(self)  
        self.setDaemon(True)  
        self._old_terminal_settings = None
        self.application = application  # 🔥 保存application引用，用于访问sr

    def start(self):  

        atexit.register(self._termios_restore)  
        Thread.start(self)  

    def run(self):  
        notification_center = NotificationCenter()  

        while True:
            # 🔥 修复：通过application访问sr，如果application不存在则使用全局sr
            sr_instance = None
            if self.application and self.application.sr:
                sr_instance = self.application.sr
            elif 'sr' in globals():
                sr_instance = sr
                
            if sr_instance and sr_instance.is_asr_status():
                # 🔥 关键修复：先重置报警状态，防止重复触发
                sr_instance.shared_value.value = 0
                sr_instance.is_asr = False
                print(f"🔄 检测到报警状态，已重置shared_value为0，防止重复触发")
                
                if sr_instance.status():
                    sr_instance.stop()
                    print(f"🔄 已停止语音识别，准备触发SIP呼叫")

                notification_center.post_notification('SIPApplicationGotInput', sender=self, data=NotificationData(input=True))
            sleep(0.1)

    def stop(self):  
        self._termios_restore()  

    def _termios_restore(self):  

        if self._old_terminal_settings is not None:  
            termios.tcsetattr(sys.stdin.fileno(), termios.TCSADRAIN, self._old_terminal_settings)  

    def _getchars(self):  
        fd = sys.stdin.fileno()  
        if os.isatty(fd):  
            self._old_terminal_settings = termios.tcgetattr(fd)  
            new = termios.tcgetattr(fd)  
            new[3] = new[3] & ~termios.ICANON & ~termios.ECHO  
            new[6][termios.VMIN] = b'\000'  
            try:  
                termios.tcsetattr(fd, termios.TCSADRAIN, new)  
                if select.select([fd], [], [], None)[0]:  
                    return sys.stdin.read(4192)  
            finally:  
                self._termios_restore()  
        else:  
            return os.read(fd, 4192)  

class RTPStatisticsThread(Thread):  
    def __init__(self, application):  
        Thread.__init__(self)  
        self.setDaemon(True)  
        self.application = application  
        self.stopped = False  

    def run(self):  
        notification_center = NotificationCenter()  
        last_active_session = None  
        while not self.stopped:  
            if self.application.active_session is not None and self.application.active_session.streams:  
                if last_active_session != self.application.active_session:  

                    last_rx_packets = 0  
                    lost_rtp_count = 0  
                last_active_session = self.application.active_session  
                audio_stream = self.application.active_session.streams[0]  
                stats = audio_stream.statistics  
                if stats is not None:  

                    rx_packets = stats['rx']['packets'] - last_rx_packets  
                    last_rx_packets = stats['rx']['packets']  
                    if rx_packets == 0:  
                        lost_rtp_count = lost_rtp_count + 1  
                    else:  
                        lost_rtp_count = 0  

                    if lost_rtp_count:  
                        notification_center.post_notification('RTPWasLost', sender=self.application.active_session, data=NotificationData(count=lost_rtp_count))  

                    msg = '%s RTP audio statistics: RTT=%d ms, packet loss=%.1f%%, jitter RX/TX=%d/%d ms\n' % (datetime.now().replace(microsecond=0), stats['rtt']['avg'] / 1000, 100.0 * stats['rx']['packets_lost'] / stats['rx']['packets'] if stats['rx']['packets'] else 0, stats['rx']['jitter']['avg'] / 1000, stats['tx']['jitter']['avg'] / 1000)  
                    notification_center.post_notification('RTPStatisticsLog', sender=self.application.active_session, data=NotificationData(line=msg))  
                
                try:  
                    video_stream = self.application.active_session.streams[1]  
                except IndexError:  
                    pass  
                else:  
                    stats = video_stream.statistics  
                    if stats is not None:  
                        msg = '%s RTP video statistics: RTT=%d ms, packet loss=%.1f%%, jitter RX/TX=%d/%d ms\n' % (datetime.now().replace(microsecond=0), stats['rtt']['avg'] / 1000, 100.0 * stats['rx']['packets_lost'] / stats['rx']['packets'] if stats['rx']['packets'] else 0, stats['rx']['jitter']['avg'] / 1000, stats['tx']['jitter']['avg'] / 1000)  
                        notification_center.post_notification('RTPStatisticsLog', sender=self.application.active_session, data=NotificationData(line=msg))  
                sleep(5)  

    def stop(self):  
        self.stopped = True  

class CancelThread(Thread):  
    def __init__(self, application):  
        Thread.__init__(self)  
        self.setDaemon(True)  
        self.application = application  
        self.stopped = False  

    def run(self):  
        while not self.stopped:  
            # 恢复正常的停止检查功能
            self.application.end_session_if_needed()  
            self.application.stop_if_needed()  
            sleep(1)  

    def stop(self):  
        self.stopped = True  



class SIPAudioApplication(SIPApplication):  

    def __init__(self):  

        self.account = None  
        self.options = None  
        self.target = None  

        self.active_session = None  
        self.answer_timers = {}  
        self.hangup_timers = {}  
        self.started_sessions = []  
        self.incoming_sessions = []  
        self.outgoing_session = None  
        self.neighbours = {}
        self.registration_succeeded = False
        self.success = False
                
        # 🔥 网络连接状态管理
        self.network_connected = True
        self.last_network_check = datetime.now()
        self.connection_retry_count = 0
        self.max_connection_retries = 5

        self.input = None  
        self.output = None  
        self.ip_address_monitor = IPAddressMonitor()
        
        # 🔥 添加网络连接监控回调
        from application.notification import NotificationCenter
        notification_center = NotificationCenter()
        notification_center.add_observer(self, name='IPAddressDidChange')  
        self.logger = None  
        self.rtp_statistics = None
        self.sr = None  # 语音识别实例，将在start方法中设置  

        # 广播配置
        self.frontend_api_url = "http://localhost:8080/api/alarm"  # 前端API地址，可配置
        self.device_id = "1035"  # 设备ID  
        
        # 🔥 新增：可配置的前端SIP号码
        # 可以通过启动参数或配置文件指定不同的前端号码
        self.frontend_sip_number = getattr(options, 'frontend_sip', '1002') if hasattr(options, 'frontend_sip') else '1002'
        self.sip_server_host = "23.84.213.246:7443"  # SIP服务器地址
        
        print(f"🔧 设备配置:")
        print(f"   设备ID: {self.device_id}")
        print(f"   目标前端号码: {self.frontend_sip_number}")
        print(f"   SIP服务器: {self.sip_server_host}")  

        self.alert_tone_generator = None
        self.voice_tone_generator = None  
        self.wave_inbound_ringtone = None   
        self.wave_outbound_ringtone = None  
        self.tone_ringtone = None  
        self.hold_tone = None

        self.ignore_local_hold = False  
        self.ignore_local_unhold = False  

        self.batch_mode = False  
        self.stop_call_thread = None  
        self.session_spool_dir = None  
        self.play_file = None  
        self.playback_wave_player = None  
        self.disable_ringtone = False  
        self.disable_hanguptone = False  

        self.enable_playback = False  
        self.play_failure_code = False  
        self.rtp_lost = False  
        self.show_rtp_statistics = False  

    def _write(self, message):  
        sys.stdout.write(message)  
        sys.stdout.flush()  

    def start(self, target, options):  
        notification_center = NotificationCenter()  

        if options.daemonize:  
            process.daemonize()  

        self.options = options  
        self.target = target

        self.auto_reconnect = options.auto_reconnect  
        self.batch_mode = options.batch_mode  
        self.enable_video = options.enable_video  
        self.log_register = options.log_register  
        self.play_failure_code = options.play_failure_code  

        self.input = InputThread(application=self) if not self.batch_mode else None  # 🔥 传递application引用  
        self.output = EventQueue(self._write)  
        self.logger = Logger(sip_to_stdout=options.trace_sip, pjsip_to_stdout=options.trace_pjsip, notifications_to_stdout=options.trace_notifications)  

        # 🔥 修复：正确设置语音识别实例
        if 'sr' in globals():
            self.sr = globals()['sr']
            print(f"✅ 语音识别实例已设置: {type(self.sr)}")
        else:
            print(f"⚠️ 警告：未找到全局sr实例")
            self.sr = None  

        notification_center.add_observer(self, sender=self)  
        notification_center.add_observer(self, sender=self.input)  
        notification_center.add_observer(self, name='SIPSessionNewIncoming')  
        notification_center.add_observer(self, name='RTPStreamDidChangeRTPParameters')  
        notification_center.add_observer(self, name='RTPStreamICENegotiationDidSucceed')  
        notification_center.add_observer(self, name='RTPStreamICENegotiationDidFail')  
        notification_center.add_observer(self, name='RTPStreamICENegotiationStateDidChange')  
        notification_center.add_observer(self, name='SIPSessionGotConferenceInfo')  
        notification_center.add_observer(self, name='TLSTransportHasChanged')  
        notification_center.add_observer(self, name='MediaStreamDidStart')  
        notification_center.add_observer(self, name='SessionMustReconnect')
        
        # 添加更多SIP事件监听来调试挂断问题
        notification_center.add_observer(self, name='SIPSessionDidFail')
        notification_center.add_observer(self, name='SIPSessionWillStart')
        notification_center.add_observer(self, name='SIPSessionDidStart')
        notification_center.add_observer(self, name='SIPSessionWillEnd')
        notification_center.add_observer(self, name='SIPSessionDidEnd')
        notification_center.add_observer(self, name='RTPWasLost')
        notification_center.add_observer(self, name='RTPStreamDidTimeout')
        
        # 🔥 添加网络连接监控
        notification_center.add_observer(self, name='IPAddressDidChange')  

        if self.input:  
            self.input.start()  
        self.output.start()  

        log.level.current = log.level.WARNING  

        Account.register_extension(AccountExtension)  
        BonjourAccount.register_extension(BonjourAccountExtension)  
        SIPSimpleSettings.register_extension(SIPSimpleSettingsExtension)  

        self.config_directory = options.config_directory or config_directory  
        self.disable_ringtone = options.disable_ringtone  
        self.disable_hanguptone = options.disable_hanguptone  
        self.auto_record = options.auto_record  
        
        try:  

            self.output.put("Using config directory: %s\n" % self.config_directory)  
            SIPApplication.start(self, FileStorage(self.config_directory))  
        except ConfigurationError as e:  

            self.output.put("Failed to load sipclient's configuration: %s\n" % str(e))  
            self.output.put("If an old configuration file is in place, delete it or move it and recreate the configuration using the sip_settings script.\n")  
            self.output.stop()  
        else:  

            self.output.put("SDK version %s, core version %s, PJSIP version %s (%s)\n" % (version, CORE_REVISION, PJ_VERSION.decode(), PJ_SVN_REVISION))  

        if options.spool_dir:  
            self.spool_dir = options.spool_dir  
        else:  
            self.spool_dir = "%s/spool/sesssions" % self.config_directory  

        try:  
            makedirs(self.spool_dir)  
        except Exception as e:  
            log.error('Failed to create spool directory at {directory}: {exception!s}'.format(directory=self.spool_dir, exception=e))  
        else:  
            self.output.put("Using spool directory %s\n" % self.spool_dir)  

        stop_app_file = "%s/stop" % self.spool_dir  
        if os.path.exists(stop_app_file):  
            os.remove(stop_app_file)  
            
        self.output.put("To stop the app: touch %s\n" % stop_app_file)  

        self.scripts_dir = "%s/scripts" % self.config_directory  
        try:  
            makedirs(self.scripts_dir)  
        except Exception as e:  
            log.error('Failed to create scripts directory at {directory}: {exception!s}'.format(directory=self.scripts_dir, exception=e))  

        self.enable_playback = options.enable_playback  
        if options.playback_dir:  
            self.playback_dir = options.playback_dir  
        else:  
            self.playback_dir = "%s/spool/playback" % self.config_directory  
            makedirs(self.playback_dir)  

        self._remove_lock()
                
        # 🔥 初始化网络监控定时器
        reactor.callLater(30, self.check_network_connectivity)

        if self.enable_playback:  
            self.playback_queue = EventQueue(self._handle_outgoing_playback)  

            active_playback_dir = self.playback_dir + '/active'  
            makedirs(active_playback_dir)  

            scripts_playback_dir = self.playback_dir + '/scripts'  
            makedirs(scripts_playback_dir)  

    def poll_playback_directory(self):  
        if self.outgoing_session:  
            reactor.callLater(0.2, self.poll_playback_directory)  
            return  

        files = list(filter(os.path.isfile, glob.glob(self.playback_dir + "/*.wav")))  
        files.sort(key=lambda x: os.path.getmtime(x))  
        for file in files:  
            if len(file.split('@')) == 2:  
                active_playback_dir = self.playback_dir + '/active'  
                basename = os.path.basename(file)  
                self.output.put("Audio recording detected: %s\n" % file)  
                filename = '%s/%s-%s' % (active_playback_dir, datetime.now().strftime("%Y%m%d-%H%M%S"), basename)  
                os.replace(file, filename)  
                play_object = {'target': os.path.splitext(basename)[0],  
                               'filename': filename}  
                self.playback_queue.put(play_object)  

        reactor.callLater(0.2, self.poll_playback_directory)  

    def _handle_outgoing_playback(self, play_object):  
        self.play_file = play_object['filename']  

        self.start_outgoing_call(play_object['target'])  
        
    def print_help(self):  

        message  = '可用的控制键：\n'  
        message += '  s: 在控制台切换SIP跟踪\n'  
        message += '  j: 在控制台切换PJSIP跟踪\n'  
        message += '  n: 在控制台切换通知跟踪\n'  
        message += '  p: 在控制台切换打印RTP统计信息\n'  
        message += '  h: 挂断活动会话\n'  
        message += '  r: 切换音频录制\n'  
        message += '  m: 静音麦克风\n'  
        message += '  i: 更改音频输入设备\n'  
        message += '  o: 更改音频输出设备\n'  
        message += '  a: 更改音频警报设备\n'  
        message += '  空格: 保持/取消保持\n'  
        message += '  Ctrl-d: 退出程序\n'  
        message += '  ?: 显示此帮助信息\n'  
        self.output.put('\n'+message+'\n')  
        # 🔥 修复：使用self.sr而不是全局sr
        if self.sr:
            self.sr.start()
        elif 'sr' in globals():
            sr.start()  # 备用方案
    def _NH_SIPApplicationWillStart(self, notification):  


        account_manager = AccountManager()  
        notification_center = NotificationCenter()  
        settings = SIPSimpleSettings()  

        for account in account_manager.iter_accounts():  
            if isinstance(account, Account):  
                account.sip.register = False  
                account.presence.enabled = False  
                account.xcap.enabled = False  
                account.message_summary.enabled = False  

        # 原来的账户选择逻辑（注释保留）
        # if self.options.account is None:  
        #     self.account = account_manager.default_account  
        # else:  
        #     possible_accounts = [account for account in account_manager.iter_accounts() if self.options.account in account.id and account.enabled]  
        #     if len(possible_accounts) > 1:  
        #         self.output.put('存在多个与 %s 匹配的账户: %s\n' % (self.options.account, ', '.join(sorted(account.id for account in possible_accounts))))  
        #         self.output.stop()  
        #         self.stop()  
        #         self.end_cancel_thread()  
        #         return  
        #     elif len(possible_accounts) == 0:  
        #         self.output.put('没有找到与 %s 匹配的已启用账户。可用且已启用的账户: %s\n' % (self.options.account, ', '.join(sorted(account.id for account in account_manager.get_accounts() if account.enabled))))  
        #         self.output.stop()  
        #         self.stop()  
        #         self.end_cancel_thread()  
        #         return  
        #     else:  
        #         self.account = possible_accounts[0]  

        # 新的硬编码账户创建
        # AccountManager 已经在上面导入了，不需要重复导入
        from sipsimple.core import SIPURI
        
        # SIP 服务器地址和端口写死在代码中
        sip_host = "23.84.213.246"
        sip_port = 7443
        
        account_id = f"{self.options.sip_username}@{sip_host}"
        
        # 尝试找到现有账户或使用默认账户
        self.account = account_manager.default_account
        if self.account is None:
            # 如果没有默认账户，尝试获取第一个可用账户
            accounts = list(account_manager.iter_accounts())
            if accounts:
                self.account = accounts[0]
                self.output.put(f'⚠️ 使用第一个可用账户: {self.account.id}\n')
            else:
                self.output.put(f'❌ 没有找到任何 SIP 账户配置，请检查 ~/.sipclient/config\n')
                self.stop()
                return
        
        # 动态配置账户参数
        if isinstance(self.account, Account):
            # 兜底账号密码配置
            username = getattr(self.options, 'sip_username', None) or '1035'
            password = getattr(self.options, 'sip_password', None) or '1234'
            
            self.account.auth.username = username
            self.account.auth.password = password
            
            # 设置 SIP 服务器地址和端口（写死）
            # 注意：不要设置 outbound_proxy，让它使用默认的 SIP 解析
            # self.account.sip.outbound_proxy = f"{sip_host}:{sip_port}"
            
            print(f"🔧 SIP 账户配置:")
            print(f"   原账户ID: {self.account.id}")
            print(f"   用户名: {username} (兜底: 1035)")
            print(f"   密码: {password} (兜底: 1234)")
            print(f"   目标服务器: {sip_host}:{sip_port} (写死在代码中)")
            print(f"   auth.username: {self.account.auth.username}")
            print(f"   auth.password: {self.account.auth.password}")
        else:
            self.output.put(f'❌ 账户类型不正确: {type(self.account)}\n')
            self.stop()
            return

        notification_center.add_observer(self, sender=self.account)  
        if isinstance(self.account, Account) and self.target is None:  
            self.account.sip.register = True  
            self.account.presence.enabled = False  
            self.account.xcap.enabled = False  
            self.account.message_summary.enabled = False  

        self.output.put('Using account %s\n' % self.account.id)  

        self.logger.start()  
        if settings.logs.trace_sip and self.logger._siptrace_filename is not None:  
            self.output.put('Logging SIP trace to file "%s"\n' % self.logger._siptrace_filename)  
        if settings.logs.trace_pjsip and self.logger._pjsiptrace_filename is not None:  
            self.output.put('Logging PJSIP trace to file "%s"\n' % self.logger._pjsiptrace_filename)  
        if settings.logs.trace_notifications and self.logger._notifications_filename is not None:  
            self.output.put('Logging notifications trace to file "%s"\n' % self.logger._notifications_filename)  

         
        settings.audio.input_device = 'H3 Audio Codec, '  
        settings.audio.output_device = 'H3 Audio Codec, ' 
        settings.audio.alert_device = None 

       

        if self.options.enable_default_devices:  
            settings.audio.input_device = 'system_default'  
            settings.audio.output_device = 'system_default'  
            settings.audio.alert_device = 'system_default'  


    def handle_notification(self, notification):

        alive_file = os.path.join(self.config_directory, 'last_notification')  
        Path(alive_file).touch()  
        
        # 记录所有可能导致会话结束的事件
        if 'Session' in notification.name or 'RTP' in notification.name:
            print(f"🔍 SIP事件: {notification.name} - sender: {type(notification.sender).__name__}")
            if hasattr(notification, 'data') and notification.data:
                if hasattr(notification.data, 'reason'):
                    print(f"🔍 事件原因: {notification.data.reason}")
                if hasattr(notification.data, 'code'):
                    print(f"🔍 事件代码: {notification.data.code}")

        handler = getattr(self, '_NH_%s' % notification.name, Null)  
        handler(notification)  

    def _NH_SIPApplicationDidStart(self, notification):  
        engine = Engine()  
        settings = SIPSimpleSettings()  

        self.rtp_statistics = RTPStatisticsThread(self)  
        self.rtp_statistics.start()  

        engine.trace_sip = self.logger.sip_to_stdout or settings.logs.trace_sip  
        engine.log_level = settings.logs.pjsip_level if (self.logger.pjsip_to_stdout or settings.logs.trace_pjsip) else 0  

        self.ip_address_monitor.start()  

        if self.enable_playback:  
            self.output.put("Polling %s for wav files\n" % self.playback_dir)  
            self.playback_queue.start()  
            reactor.callLater(3, self.poll_playback_directory)  

        self.output.put('可用的音频输入设备: %s\n' % ', '.join(['None', 'system_default'] + sorted(engine.input_devices)))  
        self.output.put('可用的音频输出设备: %s\n' % ', '.join(['None', 'system_default'] + sorted(engine.output_devices)))  
        self.output.put('可用的音频编解码器: %s\n' % ', '.join([codec.decode() for codec in engine._ua.available_codecs]))  
        self.output.put('可用的视频编解码器: %s\n' % ', '.join([codec.decode() for codec in engine._ua.available_video_codecs]))  

        if engine.video_devices:  
            self.output.put('可用的摄像头: %s\n' % ', '.join(sorted(engine.video_devices)))  

        if self.enable_video:  
            self.output.put('没有检测到摄像头，视频功能已禁用')  
            self.enable_video = False  

        if self.voice_audio_mixer.input_device == 'system_default':  
            self.output.put('正在使用的音频输入设备: %s (系统默认设备)\n' % self.voice_audio_mixer.real_input_device)  
        else:  
            self.output.put('正在使用的音频输入设备: %s\n' % self.voice_audio_mixer.input_device)  

        if self.voice_audio_mixer.output_device == 'system_default':  
            self.output.put('正在使用的音频输出设备: %s (系统默认设备)\n' % self.voice_audio_mixer.real_output_device)  
        else:  
            self.output.put('正在使用的音频输出设备: %s\n' % self.voice_audio_mixer.output_device)  

        if self.alert_audio_mixer.output_device == 'system_default':  
            self.output.put('正在使用的音频警报设备: %s (系统默认设备)\n' % self.alert_audio_mixer.real_output_device)  
        else:  
            self.output.put('正在使用的音频警报设备: %s\n' % self.alert_audio_mixer.output_device)  

        if not self.batch_mode and not self.disable_ringtone:  
            self.print_help()  

        inbound_ringtone = None
        if self.account and hasattr(self.account, 'sounds') and self.account.sounds.audio_inbound is not None:
            inbound_ringtone = self.account.sounds.audio_inbound.sound_file
        outbound_ringtone = settings.sounds.audio_outbound

        if inbound_ringtone:  
            self.wave_inbound_ringtone = WavePlayer(self.alert_audio_mixer, inbound_ringtone.path.normalized, volume=inbound_ringtone.volume, loop_count=0, pause_time=2)  
            self.alert_audio_bridge.add(self.wave_inbound_ringtone)  
    
        if not self.disable_ringtone:

            if outbound_ringtone:  
                self.wave_outbound_ringtone = WavePlayer(self.voice_audio_mixer, outbound_ringtone.path.normalized, volume=outbound_ringtone.volume, loop_count=0, pause_time=2)  
                self.voice_audio_bridge.add(self.wave_outbound_ringtone)  
            self.tone_ringtone = WavePlayer(self.voice_audio_mixer, ResourcePath('sounds/ring_tone.wav').normalized, loop_count=0, pause_time=6)  
            self.voice_audio_bridge.add(self.tone_ringtone)  
            self.hold_tone = WavePlayer(self.voice_audio_mixer, ResourcePath('sounds/hold_tone.wav').normalized, loop_count=0, pause_time=30, volume=50)  
            self.voice_audio_bridge.add(self.hold_tone)  

        if settings.tls.ca_list is None:  
            copy_default_certificates()  
            self.output.put('初始化默认的TLS证书和设置')  
            settings.tls.ca_list = os.path.join(config_directory, 'tls/ca.crt')  
            settings.tls.certificate = os.path.join(config_directory, 'tls/default.crt')  
            settings.tls.verify_server = True  
            settings.save()  

        if self.options.mute:  
            self.output.put('启动时静音麦克风\n')  
            self.voice_audio_mixer.muted = True  

        if self.target is not None:
            self.start_outgoing_call(self.target)
                
        # 🔥 初始化网络监控定时器
        reactor.callLater(30, self.check_network_connectivity)

    def _NH_SessionMustReconnect(self, notification):  
        self.output.put('重新连接会话至 %s\n' % notification.data.target)  
        self.start_outgoing_call(notification.data.target)  

    def start_outgoing_call(self, target):
        # 检查账户是否存在
        if self.account is None:
            self.output.put('❌ SIP 账户未配置，无法发起呼叫\n')
            return
            
        # 检查 target 是否有效
        if target is None:
            self.output.put('❌ 呼叫目标为空，无法发起呼叫\n')
            return

        self.target = target  

        if isinstance(self.account, BonjourAccount) and '@' not in self.target:  
            self.output.put('Bonjour模式需要在目标地址中指定主机名\n')  
            if not self.enable_playback:  
                self.stop()  
                self.end_cancel_thread()  
            return  

        if self.play_file:

            lock_file = "%s/playback.lock" % self.playback_dir  
            Path(lock_file).touch()  

        if '@' not in self.target:  
            self.target = '%s@%s' % (self.target, self.account.id.domain)  

        if not self.target.startswith('sip:') and not self.target.startswith('sips:'):  
            self.target = 'sip:' + self.target  
        
        try:  
            self.target = SIPURI.parse(self.target)  
        except SIPCoreError:  
            self.output.put('非法的SIP URI: %s\n' % self.target)  
            if not self.enable_playback:  
                self.stop()  
        else:  

            if '.' not in self.target.host.decode() and not isinstance(self.account, BonjourAccount):  
                self.target.host = '%s.%s' % (self.target.host, self.account.id.domain)  
            
            lookup = DNSLookup()  
            notification_center = NotificationCenter()  
            settings = SIPSimpleSettings()  
            notification_center.add_observer(self, sender=lookup)  
            
            self.session_spool_dir = self.spool_dir + "/" + (self.options.external_id or str(uuid.uuid1()))  

            if isinstance(self.account, Account) and self.account.sip.outbound_proxy is not None:  
                uri = SIPURI(host=self.account.sip.outbound_proxy.host, port=self.account.sip.outbound_proxy.port, parameters={'transport': self.account.sip.outbound_proxy.transport})  
                tls_name = self.account.sip.tls_name or self.account.sip.outbound_proxy.host  
            elif isinstance(self.account, Account) and self.account.sip.always_use_my_proxy:  
                uri = SIPURI(host=self.account.id.domain)  
                tls_name = self.account.sip.tls_name or self.account.id.domain  
            else:  
                uri = self.target  
                tls_name = uri.host  
                if self.account is not BonjourAccount():  
                    if self.account.id.domain == uri.host.decode():  
                        tls_name = self.account.sip.tls_name or self.account.id.domain  
                    elif "isfocus" in str(uri) and uri.host.decode().endswith(self.account.id.domain):  
                        tls_name = self.account.conference.tls_name or self.account.sip.tls_name or self.account.id.domain  
                else:  
                    is_ip_address = re.match(r"^\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}$", uri.host.decode()) or ":" in uri.host.decode()  
                    if "isfocus" in str(uri) and self.account.conference.tls_name:  
                        tls_name = self.account.conference.tls_name  
                    elif  is_ip_address and  self.account.sip.tls_name:  
                        tls_name = self.account.sip.tls_name  

            lookup.lookup_sip_proxy(uri, settings.sip.transport_list, tls_name=tls_name)  

            try:  
                makedirs(self.session_spool_dir)  
            except Exception as e:  
                log.error('未能在 {directory} 创建会话目录: {exception!s}'.format(directory=self.session_spool_dir, exception=e))  
            else:  
                # 恢复正常的停止检查线程
                if self.stop_call_thread is None:  
                    self.stop_call_thread = CancelThread(self)  
                    self.stop_call_thread.start()  
                self.output.put("停止呼叫: 触发 %s/stop\n" % self.session_spool_dir)  

    def _NH_SIPApplicationWillEnd(self, notification):  
        if isinstance(self.account, Account):  
            self.account.sip.register = False  
        self.ip_address_monitor.stop()  

    def _NH_SIPApplicationDidEnd(self, notification):

        if self.input:  
            self.input.stop()  
        self.output.stop()  
        self.output.join()  

    def _NH_SIPEngineDetectedNATType(self, notification):  
        SIPApplication._NH_SIPEngineDetectedNATType(self, notification)  
        if notification.data.succeeded:  
            self.output.put('检测到的 NAT 类型: %s\n' % notification.data.nat_type)  
    def _NH_SIPApplicationGotInput(self, notification):
        if notification.data.input:
            print(f"📞 [{datetime.now().strftime('%H:%M:%S')}] 检测到语音报警")
            
            # 检查是否已有进行中的呼叫，避免重复呼叫
            if self.outgoing_session or self.active_session:
                print(f"⚠️ 已有进行中的呼叫，跳过本次报警")
                print(f"   outgoing_session: {self.outgoing_session}")
                print(f"   active_session: {self.active_session}")
                return
            
            # 立即播放语音提示（在呼叫前，而不是连接成功后）
            print(f"🔊 播放语音提示：正在呼叫指挥中心")
            try:
                import subprocess
                subprocess.Popen(['espeak', '-v', 'zh', '正在呼叫指挥中心'], 
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            except Exception as e:
                print(f"🔊 语音提示播放失败，使用文字提示: {e}")
                print(f"🔊 语音提示：正在呼叫指挥中心")
            
            print(f"📞 开始呼叫前端: 1002@23.84.213.246:7443")
            # 恢复原来的逻辑：检测到报警后主动呼叫前端
            self.start_outgoing_call("1002@23.84.213.246:7443")



    def _NH_SIPEngineGotException(self, notification):
    
        self.output.put('An exception occured within the SIP core:\n%s\n' % notification.data.traceback)
            
        # 🔥 网络异常处理：尝试重新注册和连接
        print(f"⚠️ SIP核心异常，尝试重新连接...")
        try:
            # 重置报警状态以允许重新呼叫
            if self.sr:
                self.sr.reset_alarm_status()
                print(f"🔄 SIP异常时重置报警状态")
                
            # 延迟后尝试重新连接
            def delayed_reconnect():
                print(f"🔄 执行延迟重连")
                # 如果没有活跃会话，尝试重新注册
                if not self.active_session and not self.outgoing_session:
                    print(f"🔄 重新注册SIP账户")
                    # 重新启动注册过程
                    if hasattr(self, 'account') and self.account:
                        from sipsimple.account import AccountManager
                        account_manager = AccountManager()
                        account_manager.save_account(self.account)
                            
            reactor.callLater(10, delayed_reconnect)
        except Exception as e:
            print(f"❌ 异常处理失败: {e}")

    def _NH_SIPAccountRegistrationDidSucceed(self, notification):  
        if self.registration_succeeded:  
            return  

        contact_header = notification.data.contact_header  
        contact_header_list = notification.data.contact_header_list  
        expires = notification.data.expires  
        registrar = notification.data.registrar  

        print(f"✅ [{datetime.now().strftime('%H:%M:%S')}] SIP 注册成功！")
        print(f"   账户: {self.account.id}")
        print(f"   用户名: {self.account.auth.username}")
        print(f"   注册服务器: {registrar.address}:{registrar.port}")
        print(f"   联系地址: {contact_header.uri}")

        if self.log_register:  

            message = '%s Registered contact "%s" for sip:%s at %s:%d;transport=%s (expires in %d seconds).\n' % (  
                datetime.now().replace(microsecond=0),  
                contact_header.uri,  
                self.account.id,  
                registrar.address,  
                registrar.port,  
                registrar.transport,  
                expires)  

            if len(contact_header_list) > 1:  
                message += 'Other registered contacts:\n%s\n' % '\n'.join([  
                    '  %s (expires in %s seconds)' % (str(other_contact_header.uri), other_contact_header.expires)  
                    for other_contact_header in contact_header_list  
                    if other_contact_header.uri != notification.data.contact_header.uri  
                ])  
            self.output.put(message)  

        self.registration_succeeded = True  

    def _NH_SIPAccountRegistrationDidFail(self, notification):
        print(f"❌ [{datetime.now().strftime('%H:%M:%S')}] SIP 注册失败！")
        print(f"   账户: {self.account.id}")
        print(f"   用户名: {self.account.auth.username}")
        print(f"   错误: {notification.data.error}")
        print(f"   重试间隔: {notification.data.retry_after}秒")
            
        # 🔥 更新网络状态和重试计数
        self.network_connected = False
        self.connection_retry_count += 1
        print(f"🔄 注册失败次数: {self.connection_retry_count}/{self.max_connection_retries}")
            
        # 如果超过最大重试次数，采取更强的恢复措施
        if self.connection_retry_count >= self.max_connection_retries:
            print(f"⚠️ 达到最大重试次数，执行深度恢复")
            self.perform_deep_recovery()
            
        if self.log_register:
    
            self.output.put('%s Failed to register contact for sip:%s: %s (retrying in %.2f seconds)\n' % (
                datetime.now().replace(microsecond=0),
                self.account.id,
                notification.data.error,
                notification.data.retry_after))
    
        self.registration_succeeded = False

    def _NH_SIPAccountRegistrationDidEnd(self, notification):  
        if self.log_register:  

            self.output.put('%s Registration ended.\n' % datetime.now().replace(microsecond=0))  

    def _NH_BonjourAccountRegistrationDidSucceed(self, notification):  
        if self.log_register:  

            self.output.put('%s Registered Bonjour contact %s\n' % (datetime.now().replace(microsecond=0), notification.data.name))  

    def _NH_BonjourAccountRegistrationDidFail(self, notification):  
        pass  

    def _NH_BonjourAccountRegistrationDidEnd(self, notification):
        if self.log_register:
    
            self.output.put('%s Registration ended.\n' % datetime.now().replace(microsecond=0))
        
    def _NH_IPAddressDidChange(self, notification):
        self.output.put('Network address changed, restarting registration procedure\n')
    
        # 🔥 网络地址改变时的额外处理
        print(f"🌐 网络地址改变，执行网络恢复操作")
        try:
            # 重置所有会话状态
            if self.active_session:
                print(f"📞 结束当前活跃会话以适应网络变化")
                self.active_session.end()
            if self.outgoing_session:
                print(f"📞 取消当前外呼会话以适应网络变化")
                self.outgoing_session.end()
                
            # 重置报警状态以避免错误状态
            if self.sr:
                self.sr.reset_alarm_status()
                print(f"🔄 网络变化时重置报警状态")
                    
            # 强制重启语音识别服务以确保网络变化后正常工作
            if self.sr:
                try:
                    # 如果语音识别正在运行，先停止它
                    if self.sr.status():
                        self.sr.stop()
                        import time
                        time.sleep(1)  # 等待停止完成
                        
                    # 重置共享值
                    self.sr.shared_value.value = 0
                        
                    # 重新启动语音识别
                    self.sr.start()
                    print(f"🔄 网络变化后重启语音识别服务")
                        
                    # 验证语音识别是否正常运行
                    def verify_sr_after_network_change():
                        if self.sr and not self.sr.status():
                            print(f"⚠️ 网络变化后语音识别未正常运行，再次尝试启动")
                            try:
                                self.sr.shared_value.value = 0
                                self.sr.start()
                            except Exception as verify_error:
                                print(f"❌ 网络变化后语音识别重启失败: {verify_error}")
                        else:
                            print(f"✅ 网络变化后语音识别服务运行正常")
                        
                    # 3秒后验证
                    from twisted.internet import reactor
                    reactor.callLater(3, verify_sr_after_network_change)
                except Exception as sr_network_error:
                    print(f"❌ 网络变化后重启语音识别时出错: {sr_network_error}")
                
            # 延迟后重新开始注册
            def delayed_registration():
                print(f"🔄 执行网络变化后的延迟注册")
                if isinstance(self.account, Account):
                    self.account.sip.register = True
                
            from twisted.internet import reactor
            reactor.callLater(5, delayed_registration)
        except Exception as e:
            print(f"❌ 网络变化处理失败: {e}")
            
        if isinstance(self.account, Account):
            self.account.sip.register = True
    
    def _NH_BonjourAccountDidAddNeighbour(self, notification):
        neighbour, record = notification.data.neighbour, notification.data.record  
        now = datetime.now().replace(microsecond=0)  

        self.output.put('%s Bonjour neighbour joined: %s (%s) <%s>\n' % (now, record.name, record.host, record.uri))  

        self.neighbours[neighbour] = BonjourNeighbour(neighbour, record.uri, record.name, record.host)  

    def _NH_BonjourAccountDidUpdateNeighbour(self, notification):  
        neighbour, record = notification.data.neighbour, notification.data.record  
        now = datetime.now().replace(microsecond=0)  
        try:  
            bonjour_neighbour = self.neighbours[neighbour]  
        except KeyError:  

            self.output.put('%s Bonjour neighbour joined: "%s (%s)" <%s>\n' % (now, record.name, record.host, record.uri))  
            self.neighbours[neighbour] = BonjourNeighbour(neighbour, record.uri, record.name, record.host)  
        else:  

            self.output.put('%s Bonjour neighbour updated: "%s (%s)" <%s>\n' % (now, record.name, record.host, record.uri))  
            bonjour_neighbour.display_name = record.name  
            bonjour_neighbour.host = record.host  
            bonjour_neighbour.uri = record.uri  

    def _NH_BonjourAccountDidRemoveNeighbour(self, notification):  
        neighbour = notification.data.neighbour  
        now = datetime.now().replace(microsecond=0)  
        try:  

            bonjour_neighbour = self.neighbours.pop(neighbour)  
        except KeyError:  
            pass  
        else:  

            self.output.put('%s Bonjour neighbour left: "%s (%s)" <%s>\n' % (now, bonjour_neighbour.display_name, bonjour_neighbour.host, bonjour_neighbour.uri))  

    def _NH_DNSLookupDidSucceed(self, notification):

        notification_center = NotificationCenter()  

        results = ('%s:%s (%s)' % (result.address, result.port, result.transport.upper()) for result in notification.data.result)  
        result_text = ', '.join(results)  

        self.output.put("\nDNS lookup for %s succeeded: %s\n" % (self.target.host.decode(), result_text))  

        if self.end_session_if_needed():  
            self.stop()  
            self.end_cancel_thread()  


        self.outgoing_session = session = Session(self.account)  
        notification_center.add_observer(self, sender=session)  
        streams = [MediaStreamRegistry.AudioStream(), MediaStreamRegistry.VideoStream()] if self.enable_video else [MediaStreamRegistry.AudioStream()]  
        session.connect(ToHeader(self.target), routes=notification.data.result, streams=streams)  

    def _NH_DNSLookupDidFail(self, notification):  

        self.output.put('DNS lookup failed: %s\n' % notification.data.error)  

        self._playback_end(failed_reason='outgoing-failed-DNS')  

        if not self.enable_playback and not self.options.auto_reconnect:  
            self.stop()  
            self.end_cancel_thread()  

        self.reconnect(10)  

    def _NH_RTPStatisticsLog(self, notification):  
        if not self.show_rtp_statistics:  
            return  

        self.output.put(notification.data.line)  

    def _NH_RTPWasLost(self, notification):  
        count = notification.data.count  
        print(f"🔍 RTP丢失检测: count={count}, sender={notification.sender}")
        
        # 🔥 大幅提高RTP丢失容忍度，避免网络抖动导致挂断
        # 原来是4次就挂断，现在改为20次，并且只在连续丢失时才挂断
        if self.account.rtp.hangup_on_timeout and count >= 20:  
            self.rtp_lost = True  
            self.output.put(f'⚠️ RTP 连接严重丢失 {count} 次，自动挂断\n')
            print(f"❌ RTP连接严重丢失，挂断通话")
            notification.sender.end()
        elif count >= 10:
            # 10-19次丢失时只警告，不挂断
            self.output.put(f'⚠️ RTP 连接丢失 {count} 次，但继续保持通话\n')
            print(f"⚠️ RTP连接丢失 {count} 次，但通话继续")
        elif count >= 1:
            # 1-9次丢失时只记录，不警告
            print(f"🔍 RTP连接轻微丢失 {count} 次（正常范围）")
            
        # 🔥 额外检查：如果是短时间内的偶发丢失，不要挂断
        # 这有助于处理网络抖动和临时连接问题  

    def reconnect(self, after=5):
        if not self.auto_reconnect:
            return
            
        # 🔥 增强的重连逻辑
        print(f"🔄 准备执行重连，延迟 {after} 秒")
        try:
            # 重置报警状态以允许重新呼叫
            if self.sr:
                self.sr.reset_alarm_status()
                print(f"🔄 重连前重置报警状态")
                
            # 清理会话状态
            self.outgoing_session = None
            self.active_session = None
                
            api.sleep(after)
            notification_center = NotificationCenter()
            notification_center.post_notification('SessionMustReconnect', data=NotificationData(target=str(self.target)))
                
            # 重启语音识别服务
            if self.sr and not self.sr.status():
                self.sr.start()
                print(f"🔄 重连后重启语音识别服务")
        except Exception as e:
            print(f"❌ 重连过程中发生错误: {e}")
            # 即使重连失败也要重启语音识别
            if self.sr and not self.sr.status():
                self.sr.start()
                print(f"🔄 重连失败但仍重启语音识别服务")

    def auto_answer_allowed(self, uri):  
       if not self.options.auto_answer_uris:  
           self.output.put('Auto answer allowed for %s\n' % uri)  
           return True  

       uri = uri.split(":")[1]  
       auto_answer_uris = self.options.auto_answer_uris.split(",")  

       if uri in auto_answer_uris:  
           self.output.put('Auto answer allowed for %s\n' % uri)  
           return True  

       self.output.put('Auto answer denied for %s\n' % uri)  
       return False  

    def _NH_SIPSessionNewIncoming(self, notification):


        session = notification.sender  

        for stream in notification.data.streams:  
            if stream.type in ('audio', 'chat'):  
                break  
        else:  

            remote_identity = str(session.remote_identity.uri)  
            if session.remote_identity.display_name:  
                remote_identity = '"%s" <%s>' % (session.remote_identity.display_name, remote_identity)  

            self.output.put('Session from %s rejected due to incompatible media\n' % remote_identity)  

            session.reject(415)  
            return  

        self.session_spool_dir = self.spool_dir + "/" + str(uuid.uuid1())  

        try:  
            makedirs(self.session_spool_dir)  
        except Exception as e:  

            log.error('Failed to create session spool directory at {directory}: {exception!s}'.format(directory=self.session_spool_dir, exception=e))  
        else:  
            # 恢复正常的停止检查线程
            if self.stop_call_thread is None:  
                self.stop_call_thread = CancelThread(self)  
                self.stop_call_thread.start()  

            self.output.put("To stop the call: touch %s/stop\n" % self.session_spool_dir)  

        notification_center = NotificationCenter()  
        notification_center.add_observer(self, sender=session)  

        accepted_types = ['video', 'audio', 'chat'] if self.enable_video else ['audio', 'chat']  
        # 自动接听来自前端 1002 的呼叫
        self.options.auto_answer_interval = 0
        # 只允许来自 1002 的自动接听
        if not hasattr(self.options, 'auto_answer_uris') or not self.options.auto_answer_uris:
            self.options.auto_answer_uris = "1002@23.84.213.246"
        
        print(f"📞 准备接听来电，自动接听配置:")
        print(f"   auto_answer_interval: {self.options.auto_answer_interval}")
        print(f"   auto_answer_uris: {self.options.auto_answer_uris}")

        if self.options.auto_answer_interval is not None and self.auto_answer_allowed(str(session.remote_identity.uri)):  
            if self.options.auto_answer_interval == 0:  

                if len(self.incoming_sessions) == 0:

                    session.accept([stream for stream in session.proposed_streams if stream.type in accepted_types])  
                else:  
                    session.reject()  
                return  
            else:  
                def auto_answer():  

                    self.incoming_sessions.remove(session)  
                    if len(self.incoming_sessions) == 0:  
                        session.accept([stream for stream in session.proposed_streams if stream.type in accepted_types])  
                    else:  
                        session.reject()  

                timer = reactor.callLater(self.options.auto_answer_interval, auto_answer)  
                self.answer_timers[id(session)] = timer  

        session.send_ring_indication()  

        self.incoming_sessions.append(session)  

        if len(self.incoming_sessions) == 1:  

            self._print_new_session()  

            if not self.disable_ringtone:  
                if not self.started_sessions:  
                    if self.wave_inbound_ringtone:  
                        self.wave_inbound_ringtone.start()  
                else:  
                    self.tone_ringtone.start()  

    def _NH_SIPSessionNewOutgoing(self, notification): 
 
        session = notification.sender  

        local_identity = str(session.local_identity.uri).split(":")[1]  
        if session.local_identity.display_name:  
            local_identity = '"%s" <%s>' % (session.local_identity.display_name, local_identity)  
        remote_identity = str(session.remote_identity.uri).split(":")[1]  
        if session.remote_identity.display_name:  
            remote_identity = '"%s" <%s>' % (session.remote_identity.display_name, remote_identity)  

        self.output.put("Starting %s session from %s to %s via %s...\n" % ('video' if self.enable_video else 'audio', local_identity, remote_identity, session.route))  

    def _NH_SIPSessionGotRingIndication(self, notification):
        print(f"📞 [{datetime.now().strftime('%H:%M:%S')}] 收到振铃响应 - 前端正在响铃")
        print(f"📞 等待前端接听...")

        if self.wave_outbound_ringtone and not self.disable_ringtone:  
            self.wave_outbound_ringtone.start()  

    def _NH_SIPSessionDidFail(self, notification):  
        code = notification.data.code  
        print(f"❌ [{datetime.now().strftime('%H:%M:%S')}] SIP 会话连接失败！错误代码: {code}")
        print(f"❌ 失败原因: {notification.data.reason if hasattr(notification.data, 'reason') else '未知'}")

        self._playback_end(failed_reason='outgoing-failed-' + str(code))  
        
        session = notification.sender  
        script = "%s/%s-%s-fail" % (self.scripts_dir, str(session.remote_identity.uri).split(":")[1], session.direction)  
        self.output.put("Check for script %s\n" % script)  
        if os.path.exists(script):  
            self.output.put("Running script %s\n" % script)  
            p = subprocess.Popen(script)  

        if code and self.play_failure_code:  
            if code == 486:  
                text = 'User is busy'  
            elif code == 404:  
                text = 'User not found'  
            elif code == 480:  
                text = 'User not online'  
            elif code == 408:  
                text = 'Connection failed'  
            else:  
                text = str(notification.data.code)  
            try:  
                p = subprocess.Popen(['festival', '--tts', '--pipe'], stdin=subprocess.PIPE)  
            except FileNotFoundError:  
                pass  
            else:  
                p.communicate(text.encode())  

        if not self.disable_ringtone:  
            if session.direction == 'incoming' and session in self.incoming_sessions:  
                if self.wave_inbound_ringtone:  
                    self.wave_inbound_ringtone.stop()  
                self.tone_ringtone.stop()  
            elif session.direction == 'outgoing':  
                if self.wave_outbound_ringtone:  
                    self.wave_outbound_ringtone.stop()  

        # 🔥 修复：记录是否为outgoing_session，然后清除
        was_outgoing_session = (session is self.outgoing_session)
        if was_outgoing_session:
            self.outgoing_session = None
            print(f"🔄 呼叫失败，清除outgoing_session（错误代码: {code}）")
        
        # 🔥 修复：使用force_restart确保语音识别服务正确重启
        print(f"🔄 SIP会话失败，强制重启语音识别服务...")
        try:
            if self.sr:
                # 使用force_restart，它会正确处理所有状态
                success = self.sr.force_restart()
                if success:
                    print(f"✅ 语音识别服务强制重启成功")
                else:
                    print(f"⚠️ force_restart返回失败，尝试备用方案")
                    self.sr.shared_value.value = 0
                    self.sr.is_asr = False
                    self.sr.is_running = False
                    self.sr.process = multiprocessing.Process(target=self.sr.one_thread, args=(0, 0, 0, self.sr.shared_value))
                    self.sr.process.start()
                    self.sr.is_running = True
                    print(f"✅ 备用方案重启成功")
            elif 'sr' in globals():
                sr_instance = globals()['sr']
                if hasattr(sr_instance, 'force_restart'):
                    success = sr_instance.force_restart()
                    if success:
                        print(f"✅ 通过全局变量，语音识别服务强制重启成功")
                    else:
                        sr_instance.shared_value.value = 0
                        sr_instance.is_asr = False
                        sr_instance.is_running = False
                        sr_instance.process = multiprocessing.Process(target=sr_instance.one_thread, args=(0, 0, 0, sr_instance.shared_value))
                        sr_instance.process.start()
                        sr_instance.is_running = True
                        print(f"✅ 通过全局变量，备用方案重启成功")
        except Exception as e:
            print(f"❌ 重启语音识别服务时出错: {e}")
            # 最后的备用方案：直接创建新进程
            try:
                if self.sr:
                    self.sr.shared_value.value = 0
                    self.sr.is_asr = False
                    self.sr.is_running = False
                    import multiprocessing
                    self.sr.process = multiprocessing.Process(target=self.sr.one_thread, args=(0, 0, 0, self.sr.shared_value))
                    self.sr.process.start()
                    self.sr.is_running = True
                    print(f"✅ 最终备用方案重启成功")
            except Exception as final_error:
                print(f"❌ 最终备用方案也失败: {final_error}")
        
        if notification.data.failure_reason == 'Call completed elsewhere' or notification.data.code == 487:
            self.output.put('Session cancelled\n')  
            if was_outgoing_session:  
                if self.auto_reconnect:  
                    self.reconnect(10)  
                else:  
                    # 🔥 修复：不再调用self.stop()，只结束当前会话
                    print("🔄 呼叫已取消，不自动重连，结束当前会话")
                    self.end_cancel_thread()
            if session in self.incoming_sessions:  
                self.incoming_sessions.remove(session)  
        elif notification.data.failure_reason == 'user request':  
            self.output.put('Session rejected by user (%d %s)\n' % (notification.data.code, notification.data.reason))  
            if was_outgoing_session:
                # 🔥 修复：不再调用self.stop()，只结束当前会话
                print("🔄 呼叫被拒绝，结束当前会话")
                self.end_cancel_thread()
        else:  
            self.output.put('Session failed: %s %s\n' % (notification.data.code, notification.data.failure_reason))  
            if was_outgoing_session:
                if self.auto_reconnect:
                    self.reconnect(10)
                else:
                    # 🔥 修复：不再调用self.stop()，只结束当前会话
                    print("🔄 呼叫失败，不自动重连，结束当前会话")
                    self.end_cancel_thread()

        if id(session) in self.answer_timers:  
            timer = self.answer_timers[id(session)]  
            if timer.active():  
                timer.cancel()  
            del self.answer_timers[id(session)]  

        if self.incoming_sessions:  
            self._print_new_session()  
        elif session.direction == 'incoming':  
            if not self.disable_ringtone:  
                if self.wave_inbound_ringtone:  
                    self.wave_inbound_ringtone.stop()  
                self.tone_ringtone.stop()
    
        self.success = False
        # 🔥 修复：移除对不存在的_remove_lock()方法的调用
    
    def check_network_connectivity(self):
        """检查网络连接状态并执行必要的恢复操作"""
        try:
            print(f"🌐 检查网络连接状态...")
            current_time = datetime.now()
                
            # 检查是否应该重置重试计数（例如，如果已经成功连接了一段时间）
            if self.network_connected and self.connection_retry_count > 0:
                # 如果当前连接正常，且距离上次检查有一定时间，重置重试计数
                if (current_time - self.last_network_check).seconds > 300:  # 5分钟
                    self.connection_retry_count = 0
                    print(f"🔄 网络连接正常，重置重试计数")
                
            self.last_network_check = current_time
                
            # 检查SIP注册状态
            if not self.registration_succeeded:
                print(f"⚠️ SIP未注册，尝试重新注册")
                if isinstance(self.account, Account):
                    self.account.sip.register = True
            
            # 🔥 修复：通话期间不要重启语音识别，避免在通话中检测到关键词
            if self.active_session or self.outgoing_session:
                print(f"📞 通话进行中，跳过语音识别状态检查")
            else:
                # 检查语音识别服务状态（仅在非通话状态下）
                if self.sr and not self.sr.status():
                    print(f"🔄 语音识别服务未运行，尝试重启")
                    self.sr.start()
                
            # 定期重新安排检查
            reactor.callLater(60, self.check_network_connectivity)  # 每分钟检查一次
                
        except Exception as e:
            print(f"❌ 网络连接检查过程中发生错误: {e}")
            # 出错后仍然继续安排下一次检查
            reactor.callLater(60, self.check_network_connectivity)
        
    def perform_deep_recovery(self):
        """执行深度恢复操作"""
        try:
            print(f"🔄 执行深度恢复操作")
                
            # 重置重试计数
            self.connection_retry_count = 0
                
            # 结束所有活跃会话
            if self.active_session:
                print(f"📞 结束活跃会话以进行恢复")
                self.active_session.end()
            if self.outgoing_session:
                print(f"📞 取消外呼会话以进行恢复")
                self.outgoing_session.end()
                
            # 重置报警状态
            if self.sr:
                self.sr.reset_alarm_status()
                print(f"🔄 重置报警状态")
                
            # 重启语音识别服务
            if self.sr:
                try:
                    if self.sr.status():
                        self.sr.stop()
                        # 等待停止完成
                        import time
                        time.sleep(1)
                    
                    # 确保共享值被重置
                    self.sr.shared_value.value = 0
                    
                    # 延迟重启
                    def delayed_sr_start():
                        try:
                            self.sr.start()
                            print(f"🔄 语音识别服务已重启")
                            
                            # 额外检查：确保语音识别服务真正运行
                            def verify_sr_running():
                                if self.sr and not self.sr.status():
                                    print(f"⚠️ 语音识别服务未正常运行，尝试再次启动")
                                    try:
                                        self.sr.start()
                                    except Exception as verify_error:
                                        print(f"❌ 验证重启语音识别失败: {verify_error}")
                                else:
                                    print(f"✅ 语音识别服务运行正常")
                            
                            # 5秒后验证语音识别是否正常运行
                            reactor.callLater(5, verify_sr_running)
                        except Exception as e:
                            print(f"❌ 语音识别重启失败: {e}")
                    reactor.callLater(2, delayed_sr_start)
                except Exception as sr_error:
                    print(f"❌ 处理语音识别重启时出错: {sr_error}")
                    # 备用重启方案
                    try:
                        # 直接尝试重启
                        if hasattr(self, 'sr') and self.sr:
                            self.sr.shared_value.value = 0
                            self.sr.start()
                            print(f"🔄 使用备用方案重启语音识别服务")
                    except Exception as backup_error:
                        print(f"❌ 备用重启方案也失败: {backup_error}")
                
            # 重新初始化SIP账户
            if isinstance(self.account, Account):
                # 重新设置账户配置
                username = getattr(self.options, 'sip_username', None) or '1035'
                password = getattr(self.options, 'sip_password', None) or '1234'
                    
                self.account.auth.username = username
                self.account.auth.password = password
                    
                # 强制重新注册
                self.account.sip.register = True
                print(f"🔄 账户配置已更新，重新注册")
                
            # 标记网络为已连接
            self.network_connected = True
                
        except Exception as e:
            print(f"❌ 深度恢复过程中发生错误: {e}")
        
    def _NH_SIPSessionWillStart(self, notification):
        session = notification.sender

        # 🔥 修复：使用self.sr而不是全局sr
        if self.sr and self.sr.status():                    
            self.sr.stop()
                
        if not self.disable_ringtone:  
            if session.direction == 'incoming':  
                if self.wave_inbound_ringtone:  
                    self.wave_inbound_ringtone.stop()  
                if not self.incoming_sessions:  
                    self.tone_ringtone.stop()  
            else:  
                if self.wave_outbound_ringtone:  

                    pass

        if id(session) in self.answer_timers:  
            timer = self.answer_timers[id(session)]  
            if timer.active():  
                timer.cancel()  
            del self.answer_timers[id(session)]  

        script = "%s/%s-%s-start" % (self.scripts_dir, str(session.remote_identity.uri).split(":")[1], session.direction)  
        if os.path.exists(script):  
            self.output.put("Running script %s\n" % script)  
            p = subprocess.Popen(script)  

    def _NH_SIPSessionDidStart(self, notification):
        print(f"🔍 _NH_SIPSessionDidStart 被调用")
        if self.wave_outbound_ringtone:  
            self.wave_outbound_ringtone.stop()
        notification_center = NotificationCenter()  
        session = notification.sender  
        self.output.put('Session started with %d streams\n' % len(notification.data.streams))  
        print(f"✅ [{datetime.now().strftime('%H:%M:%S')}] SIP 会话连接成功！")
        print(f"📞 会话详情: 远端={session.remote_identity.uri}, 流数量={len(notification.data.streams)}")
        
        # 🔥 记录通话开始时间，用于监控通话持续时间
        session._call_start_time = datetime.now()
        print(f"⏰ 通话开始时间: {session._call_start_time.strftime('%H:%M:%S')}")
        
        # 🔥 关键修复：SIP连接成功后重置报警状态并停止语音识别，避免通话中检测到关键词
        try:
            if self.sr:
                old_status = self.sr.get_alarm_status()
                self.sr.reset_alarm_status()
                print(f"🔄 SIP连接成功，报警状态从 {old_status} 重置为 0")
                
                # 🔥 通话期间停止语音识别，避免在通话中检测到关键词创建新报警
                if self.sr.status():
                    self.sr.stop()
                    print(f"🔇 通话开始，停止语音识别（避免通话中检测到关键词）")
            else:
                print(f"⚠️ 无法访问语音识别实例，尝试全局重置")
                # 尝试通过全局变量重置
                try:
                    if 'sr' in globals():
                        old_status = globals()['sr'].get_alarm_status()
                        globals()['sr'].reset_alarm_status()
                        if globals()['sr'].status():
                            globals()['sr'].stop()
                        print(f"🔄 通过全局变量重置报警状态从 {old_status} 为 0，并停止语音识别")
                    else:
                        import __main__
                        if hasattr(__main__, 'sr'):
                            old_status = __main__.sr.get_alarm_status()
                            __main__.sr.reset_alarm_status()
                            if __main__.sr.status():
                                __main__.sr.stop()
                            print(f"🔄 通过全局变量重置报警状态从 {old_status} 为 0，并停止语音识别")
                except:
                    print(f"⚠️ 全局变量重置也失败")
        except Exception as e:
            print(f"❌ 重置报警状态失败: {e}")
        
        # 🔥 启动通话持续时间监控
        def monitor_call_duration():
            if session in self.started_sessions:
                duration = datetime.now() - session._call_start_time
                duration_seconds = int(duration.total_seconds())
                print(f"📞 通话进行中: {duration_seconds}秒 (远端: {session.remote_identity.uri})")
                # 每30秒打印一次
                reactor.callLater(30, monitor_call_duration)
        
        # 5秒后开始监控（给通话建立一些时间）
        reactor.callLater(5, monitor_call_duration)
        
        if session.remote_user_agent is not None:  
            self.output.put('Remote SIP User Agent is "%s"\n' % session.remote_user_agent)  

        for stream in notification.data.streams:  
            if stream.type in ('audio', 'video'):  
                self.output.put('%s stream established using %s codec at %sHz\n' % (stream.type.title(), stream.codec.capitalize(), stream.sample_rate))  

                if stream.ice_active:  
                    self.output.put('%s RTP endpoints %s:%d (ICE type %s) <-> %s:%d (ICE type %s)\n' % (stream.type.title(), stream.local_rtp_address,  
                                                                                                            stream.local_rtp_port,  
                                                                                                            stream.local_rtp_candidate.type.lower(),  
                                                                                                            stream.remote_rtp_address,  
                                                                                                            stream.remote_rtp_port,  
                                                                                                            stream.remote_rtp_candidate.type.lower()))  
                else:  
                    self.output.put('%s RTP endpoints %s:%d <-> %s:%d\n' % (stream.type.title(),  
                                                                           stream.local_rtp_address,  
                                                                           stream.local_rtp_port,  
                                                                           stream.remote_rtp_address,  
                                                                           stream.remote_rtp_port))  
                if stream.encryption.active:  
                    self.output.put('%s stream is encrypted using %s (%s)\n' % (stream.type.title(), stream.encryption.type, stream.encryption.cipher))  

        self.started_sessions.append(session)  
        if self.active_session is not None:  
            self.active_session.hold()  

        self.active_session = session
        
        # 🔥 修复：呼叫成功时清除outgoing_session，避免重复呼叫检查失败
        if session is self.outgoing_session:
            self.outgoing_session = None
            print(f"🔄 呼叫成功，清除outgoing_session（会话已建立）")  
        if len(self.started_sessions) > 1:  
            message = 'Connected sessions:\n'  
            for session in self.started_sessions:  
                identity = str(session.remote_identity.uri)  
                if session.remote_identity.display_name:  
                    identity = '"%s" <%s>' % (session.remote_identity.display_name, identity)  
                message += '  Session %s (%d/%d) - %s\n' % (identity, self.started_sessions.index(session)+1, len(self.started_sessions), 'active' if session is self.active_session else 'on hold')  
            message += 'Press arrow keys to switch the active session\n'  
            self.output.put(message)  
        else:
            # 移除这里的语音播报，因为已经在检测到报警时播放了
            print(f"📞 SIP会话已建立，通话开始")

        if self.incoming_sessions:  
            if not self.disable_ringtone:  
                self.tone_ringtone.start()  
            self._print_new_session()  

        for stream in notification.data.streams:  
            notification_center.add_observer(self, sender=stream)  

        # 🔥 完全禁用自动挂断功能，避免通话被意外终止
        print(f"🔍 检查自动挂断配置:")
        if hasattr(self.options, 'auto_hangup_interval'):
            print(f"🔍 auto_hangup_interval = {self.options.auto_hangup_interval}")
            if self.options.auto_hangup_interval is not None:
                print(f"⚠️ 检测到自动挂断配置，但已被禁用以保持通话")
        else:
            print(f"🔍 auto_hangup_interval 属性不存在")
        
        # 原来的自动挂断逻辑（已完全禁用）
        # if hasattr(self.options, 'auto_hangup_interval') and self.options.auto_hangup_interval is not None:  
        #     if self.options.auto_hangup_interval == 0:  
        #         session.end()  
        #     else:  
        #         timer = reactor.callLater(self.options.auto_hangup_interval, session.end)  
        #         self.hangup_timers[id(session)] = timer
        
        print(f"✅ 自动挂断已禁用，通话将持续进行直到手动挂断")  

        if self.auto_record:  
            settings = SIPSimpleSettings()  
            audio_stream = self.active_session.streams[0]  
            direction = session.direction  
            remote = "%s@%s" % (session.remote_identity.uri.user, session.remote_identity.uri.host)  
            filename = "%s-%s-%s.wav" % (datetime.now().strftime("%Y%m%d-%H%M%S"), remote, direction)  
            path = os.path.join(settings.audio.directory.normalized, session.account.id, datetime.now().strftime("%Y%m%d"))  
            makedirs(path)  
            audio_stream.start_recording(os.path.join(path, filename))  

    def _NH_SIPSessionWillEnd(self, notification):
        print(f"🔍 _NH_SIPSessionWillEnd 被调用 - 会话即将结束")
        print(f"🔍 挂断发起者: {getattr(notification.data, 'originator', 'unknown')}")
        print(f"🔍 挂断原因: {getattr(notification.data, 'reason', 'unknown')}")
        print(f"🔍 挂断代码: {getattr(notification.data, 'code', 'unknown')}")
        
        if self.wave_outbound_ringtone:  
            self.wave_outbound_ringtone.stop()

        notification_center = NotificationCenter()  

        # 设备端不需要挂断定时器，由前端控制
        session = notification.sender

        if id(session) in self.hangup_timers:  
            timer = self.hangup_timers[id(session)]  
            if timer.active():  
                timer.cancel()  
            del self.hangup_timers[id(session)]  

        if not self.disable_hanguptone:  
            hangup_tone = WavePlayer(self.voice_audio_mixer, ResourcePath('sounds/hangup_tone.wav').normalized)  
            notification_center.add_observer(self, sender=hangup_tone)  
            self.voice_audio_bridge.add(hangup_tone)  
            hangup_tone.start()  

    def end_session_if_needed(self):  
        if not self.session_spool_dir:  
            return False  

        stop_call_file = self.session_spool_dir + "/stop"  
        
        # 检查停止文件是否存在
        if os.path.exists(stop_call_file):
            print(f"🔍 发现停止文件: {stop_call_file}")
            try:
                # 获取文件创建时间
                mtime = os.path.getmtime(stop_call_file)
                create_time = datetime.fromtimestamp(mtime)
                print(f"🔍 停止文件创建时间: {create_time}")
                
                # 读取文件内容（如果有的话）
                try:
                    with open(stop_call_file, 'r') as f:
                        content = f.read().strip()
                        if content:
                            print(f"🔍 停止文件内容: {content}")
                        else:
                            print(f"🔍 停止文件为空")
                except:
                    print(f"🔍 无法读取停止文件内容")
            except Exception as e:
                print(f"� 检查停止文件读时出错: {e}")

            if self.active_session is not None:  
                print(f"🔍 因停止文件存在，结束活动会话")
                self.output.put('Ending audio session...\n')  
                self.active_session.end()  

            elif self.outgoing_session is not None:  
                print(f"🔍 因停止文件存在，结束外呼会话")
                self.outgoing_session.end()  

            elif self.incoming_sessions:  
                print(f"🔍 因停止文件存在，拒绝来电会话")
                session = self.incoming_sessions.pop(0)  
                session.reject()  

            return True  

        return False  

    def stop_if_needed(self):  
        stop_file = self.spool_dir + "/stop"  

        if stop_file and os.path.exists(stop_file):
            print(f"🔍 发现全局停止文件: {stop_file}，准备停止应用")

            if self.active_session is not None:  
                self.output.put('Ending audio session...\n')  
                self.active_session.end()  

            elif self.outgoing_session is not None:  
                self.outgoing_session.end()  

            elif self.incoming_sessions:  
                session = self.incoming_sessions.pop(0)  
                session.reject()

            self.stop()  
            self.end_cancel_thread()  
        else:
            # 每10次循环检查一次，减少日志输出
            if not hasattr(self, '_stop_check_count'):
                self._stop_check_count = 0
            self._stop_check_count += 1
            if self._stop_check_count % 10 == 0:
                print(f"🔍 检查停止文件: {stop_file} (不存在，继续运行)")  

    def end_cancel_thread(self):  

        if self.stop_call_thread is not None:

            self.stop_call_thread.stop()  
            self.stop_call_thread = None  

        if self.session_spool_dir:  
            try:  
                shutil.rmtree(self.session_spool_dir)  
            except OSError:  
                pass  
        self.session_spool_dir = None  


    def _NH_TLSTransportHasChanged(self, notification):  
        self.output.put('TLS verify server: %s\n' % notification.data.verify_server)  
        self.output.put('TLS certificate: %s\n' % notification.data.certificate)  
        if notification.data.certificate:  
            try:  
                contents = open(os.path.expanduser(notification.data.certificate), 'rb').read()  
                certificate = X509Certificate(contents)  
            except (GNUTLSError, OSError) as e:  
                self.output.put('Cannot read TLS certificate: %s\n' % str(e))  
            else:  
                self.output.put('TLS Subject: %s\n' % certificate.subject)  

    def _NH_SIPSessionDidEnd(self, notification):  
        self.end_cancel_thread()  
        reactor.callLater(0.1, self._remove_lock)  

        session = notification.sender  
        
        print(f"📞 [{datetime.now().strftime('%H:%M:%S')}] SIP 会话结束")
        print(f"   远端: {session.remote_identity.uri}")
        print(f"   结束原因: {notification.data.end_reason}")
        print(f"   发起方: {notification.data.originator}")
        
        # 🔥 计算并显示通话持续时间
        if hasattr(session, '_call_start_time'):
            call_duration = datetime.now() - session._call_start_time
            duration_seconds = int(call_duration.total_seconds())
            duration_minutes = duration_seconds // 60
            duration_secs = duration_seconds % 60
            print(f"⏰ 通话持续时间: {duration_minutes}分{duration_secs}秒")
            
            if duration_seconds < 5:
                print(f"⚠️ 警告：通话时间过短({duration_seconds}秒)，可能存在自动挂断问题！")
            elif duration_seconds < 30:
                print(f"⚠️ 注意：通话时间较短({duration_seconds}秒)")
            else:
                print(f"✅ 通话时间正常({duration_seconds}秒)")
        else:
            print(f"⚠️ 无法计算通话时间（缺少开始时间记录）")
        
        # 🔥 紧急修复：会话结束时强制重启语音识别服务，确保服务真正运行
        print(f"🔄 会话结束，强制重启语音识别服务...")
        try:
            if self.sr:
                # 使用新的强制重启方法
                success = self.sr.force_restart()
                if success:
                    print(f"✅ 语音识别服务强制重启成功")
                else:
                    print(f"⚠️ 语音识别服务强制重启返回失败，尝试备用方案")
                    # 备用方案
                    self.sr.reset_alarm_status()
                    if self.sr.status():
                        self.sr.stop()
                        import time
                        time.sleep(1)
                    self.sr.start()
                    print(f"✅ 备用方案重启成功")
            elif 'sr' in globals():
                # 尝试通过全局变量重启
                sr_instance = globals()['sr']
                if hasattr(sr_instance, 'force_restart'):
                    success = sr_instance.force_restart()
                    if success:
                        print(f"✅ 通过全局变量，语音识别服务强制重启成功")
                    else:
                        sr_instance.reset_alarm_status()
                        if sr_instance.status():
                            sr_instance.stop()
                            import time
                            time.sleep(1)
                        sr_instance.start()
                        print(f"✅ 通过全局变量，备用方案重启成功")
                else:
                    sr_instance.reset_alarm_status()
                    sr_instance.shared_value.value = 0
                    if sr_instance.status():
                        sr_instance.stop()
                        import time
                        time.sleep(1)
                    sr_instance.start()
                    print(f"✅ 通过全局变量，语音识别服务已重启")
        except Exception as e:
            print(f"❌ 重启语音识别服务时出错: {e}")
            
            # 最后的备用方案
            try:
                if self.sr:
                    self.sr.reset_alarm_status()
                    self.sr.shared_value.value = 0
                    if self.sr.status():
                        self.sr.stop()
                        import time
                        time.sleep(1)
                    self.sr.start()
                    print(f"✅ 最终备用方案重启成功")
            except Exception as final_error:
                print(f"❌ 最终备用方案也失败: {final_error}")
        
        if hasattr(notification.data, 'code'):
            print(f"   状态码: {notification.data.code}")
        if hasattr(notification.data, 'reason'):
            print(f"   详细原因: {notification.data.reason}")

        if session is not self.active_session:  
            identity = str(session.remote_identity.uri)  
            if session.remote_identity.display_name:  
                identity = '"%s" <%s>' % (session.remote_identity.display_name, identity)  
        else:  
            identity = '\b'  

        if notification.data.end_reason == 'user request':  
            self.output.put('Session %s ended by %s party\n' % (identity, notification.data.originator))  
        else:  
            self.output.put('Session %s ended due to error: %s\n' % (identity, notification.data.end_reason))  

        if session.end_time and session.start_time:  
            duration = session.end_time - session.start_time  
            seconds = duration.seconds if duration.microseconds < 500000 else duration.seconds+1  
            minutes, seconds = seconds // 60, seconds % 60  
            hours, minutes = minutes // 60, minutes % 60  
            hours += duration.days * 24  
            if not minutes and not hours:  
                duration_text = '%d seconds' % seconds  
            elif not hours:  
                duration_text = '%02d:%02d' % (minutes, seconds)  
            else:  
                duration_text = '%02d:%02d:%02d' % (hours, minutes, seconds)  
            self.output.put('Session duration was %s\n' % duration_text)  
            

        try:  
            self.started_sessions.remove(session)  
        except ValueError:  
            self.output.put('Session ended without starting')  
            return  

        if session is self.active_session:  
            if self.started_sessions:  
                self.active_session = self.started_sessions[0]  
                self.active_session.unhold()  
                self.ignore_local_unhold = True  
                identity = str(self.active_session.remote_identity.uri)  
                if self.active_session.remote_identity.display_name:  
                    identity = '"%s" <%s>' % (self.active_session.remote_identity.display_name, identity)  
                self.output.put('Active audio session: "%s" (%d/%d)\n' % (identity, self.started_sessions.index(self.active_session)+1, len(self.started_sessions)))

            else:  
                self.active_session = None
        
        # 🔥 修复：会话结束时清除outgoing_session
        if session is self.outgoing_session:
            self.outgoing_session = None
            print(f"🔄 会话结束，清除outgoing_session")  




        script = "%s/%s-%s-end" % (self.scripts_dir, str(session.remote_identity.uri).split(":")[1], session.direction)  
        if os.path.exists(script):  
            self.output.put("Running script %s\n" % script)  
            p = subprocess.Popen(script)  

        on_hold_streams = [stream for stream in chain(*(session.streams for session in self.started_sessions)) if stream.on_hold]  
        if not on_hold_streams and self.hold_tone and self.hold_tone.is_active:  
            self.hold_tone.stop()  

        self.success = True  


    def _NH_SIPSessionDidChangeHoldState(self, notification):  
        session = notification.sender  
        if notification.data.on_hold:  
            if notification.data.originator == 'remote':  
                if session is self.active_session:  
                    self.output.put('Remote party has put the audio session on hold\n')  
                else:  
                    identity = str(session.remote_identity.uri)  
                    if session.remote_identity.display_name:  
                        identity = '"%s" <%s>' % (session.remote_identity.display_name, identity)  
                    self.output.put('%s has put the audio session on hold\n' % identity)  
            elif not self.ignore_local_hold:  
                if session is self.active_session:  
                    self.output.put('Session is put on hold\n')  
                else:  
                    identity = str(session.remote_identity.uri)  
                    if session.remote_identity.display_name:  
                        identity = '"%s" <%s>' % (session.remote_identity.display_name, identity)  
                    self.output.put('Session %s is put on hold\n' % identity)  
            else:  
                self.ignore_local_hold = False  
        else:  
            if notification.data.originator == 'remote':  
                if session is self.active_session:  
                    self.output.put('Remote party has taken the audio session out of hold\n')  
                else:  
                    identity = str(session.remote_identity.uri)  
                    if session.remote_identity.display_name:  
                        identity = '"%s" <%s>' % (session.remote_identity.display_name, identity)  
                    self.output.put('%s has taken the audio session out of hold\n' % identity)  
            elif not self.ignore_local_unhold:  
                if session is self.active_session:  
                    self.output.put('Session is taken out of hold\n')  
                else:  
                    identity = str(session.remote_identity.uri)  
                    if session.remote_identity.display_name:  
                        identity = '"%s" <%s>' % (session.remote_identity.display_name, identity)  
                    self.output.put('Session %s is taken out of hold\n' % identity)  
            else:  
                self.ignore_local_unhold = False  

    def _NH_SIPSessionNewProposal(self, notification):

        if notification.data.originator == 'remote':  
            session = notification.sender  
            accepted_types = ['video', 'audio', 'chat'] if self.enable_video else ['audio', 'chat']  
            streams = [stream for stream in notification.data.proposed_streams if stream.type in accepted_types]  
            if streams:  
                session.accept_proposal(streams)  
            else:  
                session.reject_proposal(488)  

    def _NH_AudioStreamGotDTMF(self, notification):  
        notification_center = NotificationCenter()  
        digit = notification.data.digit  
        filename = 'sounds/dtmf_%s_tone.wav' % {'*': 'star', '#': 'pound'}.get(digit, digit)  
        self.output.put('DTMF code received: %s\n' % digit)  
        wave_player = WavePlayer(self.voice_audio_mixer, ResourcePath(filename).normalized)  
        notification_center.add_observer(self, sender=wave_player)  
        self.voice_audio_bridge.add(wave_player)  
        wave_player.start()  

    def _NH_SIPSessionGotConferenceInfo(self, notification):  

        info = notification.data.conference_info  

        self.output.put('Conference users: %s\n' % ", ".join(user.entity.split(":")[1] for user in info.users))  

        if info.conference_description.resources:  
            for file in info.conference_description.resources.files:  
                self.output.put('Conference shared file: %s (%s bytes)\n' % (file.name, file.size))  

    def _NH_RTPStreamDidTimeout(self, notification):  
        print(f"🔍 RTP超时检测: {datetime.now().strftime('%H:%M:%S')}")
        self.output.put('RTP timeout detected, but auto-hangup is disabled for stability\n')  

        stream = notification.sender  
        
        # 🔥 完全禁用RTP超时自动挂断，避免通话被意外终止
        # 原来的逻辑会在RTP超时时自动挂断，这可能是导致35秒挂断的原因
        print(f"⚠️ RTP流超时，但已禁用自动挂断以保持通话稳定")
        print(f"   流类型: {stream.type if hasattr(stream, 'type') else 'unknown'}")
        
        # 不执行自动挂断，让通话继续
        # if self.account.rtp.hangup_on_timeout:  
        #     try:  
        #         session = next(session for session in self.started_sessions if stream in session.streams)  
        #     except StopIteration:  
        #         self.output.put('Session not found')  
        #     else:  
        #         session.end()  
        
        # 🔥 可选：记录RTP超时但不挂断
        try:  
            session = next(session for session in self.started_sessions if stream in session.streams)  
            print(f"🔍 RTP超时的会话: {session.remote_identity.uri}")
            print(f"🔍 会话持续时间: {datetime.now() - session._call_start_time if hasattr(session, '_call_start_time') else '未知'}")
        except StopIteration:  
            print(f"🔍 未找到对应的会话")
        
        print(f"✅ RTP超时处理完成，通话继续进行")  

    def _NH_RTPStreamICENegotiationStateDidChange(self, notification):  

        data = notification.data  

        if data.state == 'GATHERING':  
            self.output.put("Gathering ICE Candidates...\n")  
        elif data.state == 'NEGOTIATION_START':  
            self.output.put("Connecting...\n")  
        elif data.state == 'NEGOTIATING':  
            self.output.put("Negotiating ICE...\n")  
        elif data.state == 'GATHERING_COMPLETE':  
            self.output.put("Gathering Complete\n")  
        elif data.state == 'RUNNING':  
            self.output.put("ICE Negotiation Succeeded\n")  
        elif data.state == 'FAILED':  
            self.output.put("ICE Negotiation Failed\n", True)  

    def _NH_RTPStreamICENegotiationDidFail(self, notification):  

        stream = notification.sender  
        self.output.put('%s ICE negotiation failed: %s' % (notification.sender.type, notification.data.reason))  

    def _NH_MediaStreamDidStart(self, notification):

        stream = notification.sender  
        print(f"🔍 MediaStreamDidStart: stream.type={stream.type}, play_file={self.play_file}")

        # 原有的播放文件逻辑（用于播放目录模式）
        if stream.type == 'audio' and self.play_file:
            print(f"🔍 开始播放文件: {self.play_file}")

            script = "%s/scripts/%s-playback-start" % (self.playback_dir, self.target)  

            if os.path.exists(script):  
                self.output.put("Running script %s\n" % script)  
                p = subprocess.Popen(script)  
            else:  
                self.output.put("Script does not exist %s\n" % script)  

            self.playback_wave_player = WavePlayer(self.voice_audio_mixer, ResourcePath(self.play_file).normalized)  
            notification_center = NotificationCenter()  

            notification_center.add_observer(self, sender=self.playback_wave_player)  
            self.output.put("Playback file %s\n" % self.play_file)  

            stream.bridge.add(self.playback_wave_player)  

            self.playback_wave_player.start()
        else:
            print(f"🔍 不播放文件: stream.type={stream.type}, play_file={self.play_file}")
            print(f"🔍 媒体流已建立，等待会话完全启动")  

    def _NH_RTPStreamICENegotiationDidSucceed(self, notification):  
        stream = notification.sender  
        self.output.put('%s ICE negotiation succeeded\n' % stream.type)  
        self.output.put('%s RTP endpoints: %s:%d (%s) <-> %s:%d (%s)\n' % (stream.type, stream.local_rtp_address,  
                                                                        stream.local_rtp_port,  
                                                                        stream.local_rtp_candidate.type.lower(),  
                                                                        stream.remote_rtp_address,  
                                                                        stream.remote_rtp_port,  
                                                                        stream.remote_rtp_candidate.type.lower()))  

        if stream.local_rtp_candidate.type.lower() != 'relay' and stream.remote_rtp_candidate.type.lower() != 'relay':  
            self.output.put('%s stream is peer to peer\n' % stream.type)  
        else:  
            self.output.put('%s stream is relayed by server\n' % stream.type)  

    def _NH_RTPStreamDidChangeHoldState(self, notification):  
        if notification.data.on_hold:  

            if self.hold_tone and not self.hold_tone.is_active:  
                self.hold_tone.start()  
        else:  

            on_hold_streams = [stream for stream in chain(*(session.streams for session in self.started_sessions)) if stream is not notification.sender and stream.on_hold]  

            if self.hold_tone and not on_hold_streams and self.hold_tone.is_active:  
                self.hold_tone.stop()  

    def _NH_RTPStreamDidChangeRTPParameters(self, notification):  
        stream = notification.sender  

        self.output.put('Audio RTP parameters changed:\n')  
        self.output.put('Audio stream using "%s" codec at %sHz\n' % (stream.codec, stream.sample_rate))  
        self.output.put('Audio RTP endpoints %s:%d <-> %s:%d\n' % (stream.local_rtp_address, stream.local_rtp_port, stream.remote_rtp_address, stream.remote_rtp_port))  

        if stream.encryption.active:  
            self.output.put('RTP audio stream is encrypted using %s (%s)\n' % (stream.encryption.type, stream.encryption.cipher))  

    def _NH_RTPStreamZRTPLog(self, notification):  

        if 'Dropping packet' in notification.data.message:  
            return  

    def _NH_RTPStreamDidEnableEncryption(self, notification):  
        stream = notification.sender  

        self.output.put("%s encryption activated using %s (%s)\n" % (stream.type.title(), stream.encryption.type, stream.encryption.cipher))  

        if stream.encryption.type == 'ZRTP':  
            peer_name = stream.encryption.zrtp.peer_name if stream.encryption.zrtp.peer_name else None  
            sas = stream.encryption.zrtp.sas.decode() if isinstance(stream.encryption.zrtp.sas, bytes) else stream.encryption.zrtp.sas  
            self.output.put("ZRTP secret is %s\n" % sas)  
            self.output.put("ZRTP peer name is %s\n" % (peer_name or 'not set'))  
            self.output.put("ZRTP peer is %s\n" % ('verified' if stream.encryption.zrtp.verified else 'not verified'))  

    def _NH_ChatStreamGotMessage(self, notification):  

        if not notification.data.message.content_type.startswith("text/"):  
            return  

        self.output.put(notification.data.message.content)  

    def _NH_AudioStreamDidStartRecording(self, notification):  
        self.output.put('Recording audio to %s\n' % notification.data.filename)  

    def _NH_AudioStreamDidStopRecording(self, notification):  
        self.output.put('Stopped recording audio to %s\n' % notification.data.filename)  

    def _NH_WavePlayerDidFail(self, notification):

        notification_center = NotificationCenter()  

        notification_center.remove_observer(self, sender=notification.sender)  
        self.output.put('Failed to play %s: %s\n' % (notification.sender.filename, notification.data.error))  
        
        print(f"🔍 WavePlayerDidFail: {notification.sender.filename}")
        print(f"🔍 playback_wave_player: {self.playback_wave_player}")
        print(f"🔍 play_file: {self.play_file}")

        if notification.sender == self.playback_wave_player or self.play_file:  
            # 设备端不因播放文件结束而挂断，由前端控制
            # if self.active_session:  
            #     self.active_session.end()  
            print(f"🔍 播放文件失败，但不挂断会话")
            pass  


        self._playback_end(failed_reason='outgoing-failed-playback')  

    def _NH_WavePlayerDidEnd(self, notification):  
        notification_center = NotificationCenter()  
        notification_center.remove_observer(self, sender=notification.sender)  
        
        print(f"🔍 WavePlayerDidEnd: {notification.sender.filename}")
        print(f"🔍 playback_wave_player: {self.playback_wave_player}")

        self._playback_end()  

        if notification.sender == self.playback_wave_player:  
            # 设备端不因播放结束而挂断，由前端控制
            # self.active_session.end()
            print(f"🔍 播放文件结束，但不挂断会话")
            pass  

    def _playback_end(self, failed_reason=None):  
        print(f"🔍 _playback_end 被调用: failed_reason={failed_reason}, play_file={self.play_file}")

        if not self.play_file:
            print(f"🔍 没有 play_file，直接返回")
            return  

        print(f"🔍 处理 playback_end 逻辑")
        settings = SIPSimpleSettings()  

        if failed_reason or not self.auto_record:  
            save_path = os.path.join(settings.audio.directory.normalized, self.account.id, datetime.now().strftime("%Y%m%d"))  
            makedirs(save_path)  
            base = Path(self.play_file).stem  
            ext = Path(self.play_file).suffix  
            save_path = save_path + '/' + base + '-' + (failed_reason or 'outgoing') + ext  
            self.output.put("Saved playback file to %s\n" % save_path)  
            os.rename(self.play_file, save_path)  

        if not failed_reason:
            print(f"🔍 播放 roger_beep")
            rogertone = settings.sounds.roger_beep  
            roger_tone = WavePlayer(SIPApplication.voice_audio_mixer, rogertone.path.normalized)  
            SIPApplication.voice_audio_bridge.add(roger_tone)  
            roger_tone.start()  
        else:  
     
            hangup_tone = WavePlayer(SIPApplication.voice_audio_mixer, ResourcePath('sounds/hangup_tone.wav').normalized)  
            SIPApplication.voice_audio_bridge.add(hangup_tone)  
            hangup_tone.start()  

        script = "%s/scripts/%s-playback-end" % (self.playback_dir, self.target)  

        if os.path.exists(script):  
            self.output.put("Running script %s\n" % script)  
            p = subprocess.Popen(script)  

        if os.path.exists(self.play_file):  
            try:  
                os.remove(self.play_file)  
            except OSError:  
                pass  

        self.play_file = None  

    def _remove_lock(self):  
        self.outgoing_session = None  
        lock_file = "%s/playback.lock" % self.playback_dir  
        if os.path.exists(lock_file):  
            self.output.put("Lock file %s removed\n" % lock_file)  
            os.remove(lock_file)

        sleep(1)
        
        # 🔥 改进的语音识别恢复逻辑
        try:
            # 强制重置报警状态并恢复语音识别
            if self.sr:
                old_status = self.sr.get_alarm_status()
                self.sr.reset_alarm_status()  # 强制重置为0
                
                if not self.sr.status():  # 如果语音识别未运行
                    self.sr.start()
                    print(f"🔄 _remove_lock: 报警状态从 {old_status} 重置为 0，语音识别已恢复")
                else:
                    print(f"🔄 _remove_lock: 报警状态从 {old_status} 重置为 0，语音识别已在运行")
            else:
                # 尝试通过全局变量恢复（兼容旧代码）
                try:
                    import __main__
                    if hasattr(__main__, 'sr'):
                        old_status = __main__.sr.get_alarm_status()
                        __main__.sr.reset_alarm_status()  # 强制重置为0
                        
                        if not __main__.sr.status():
                            __main__.sr.start()
                            print(f"🔄 _remove_lock: 通过全局变量，报警状态从 {old_status} 重置为 0，语音识别已恢复")
                        else:
                            print(f"🔄 _remove_lock: 通过全局变量，报警状态从 {old_status} 重置为 0，语音识别已在运行")
                except:
                    pass
        except Exception as e:
            print(f"❌ _remove_lock: 恢复语音识别失败: {e}")
            # 备用恢复方案：使用全局sr（兼容旧代码）
            try:
                import __main__
                if hasattr(__main__, 'sr'):
                    if __main__.sr.is_asr_status() is False:
                        if not __main__.sr.status():                    
                            __main__.sr.start()
                            print(f"🔄 _remove_lock: 使用备用方案（全局sr）恢复语音识别")
            except Exception as backup_error:
                print(f"❌ _remove_lock: 备用恢复方案也失败: {backup_error}")        

    def _NH_DefaultAudioDeviceDidChange(self, notification):  
        SIPApplication._NH_DefaultAudioDeviceDidChange(self, notification)  

        if notification.data.changed_input and self.voice_audio_mixer.input_device == 'system_default':  
            self.output.put('Switched default input device to: %s\n' % self.voice_audio_mixer.real_input_device)  

        if notification.data.changed_output and self.voice_audio_mixer.output_device == 'system_default':  
            self.output.put('Switched default output device to: %s\n' % self.voice_audio_mixer.real_output_device)  

        if notification.data.changed_output and self.alert_audio_mixer.output_device == 'system_default':  
            self.output.put('Switched alert device to: %s\n' % self.alert_audio_mixer.real_output_device)  

    def _NH_AudioDevicesDidChange(self, notification):  

        old_devices = set(notification.data.old_devices)  
        new_devices = set(notification.data.new_devices)  

        added_devices = new_devices - old_devices  
        removed_devices = old_devices - new_devices  

        changed_input_device = self.voice_audio_mixer.real_input_device in removed_devices  
        changed_output_device = self.voice_audio_mixer.real_output_device in removed_devices  
        changed_alert_device = self.alert_audio_mixer.real_output_device in removed_devices  

        SIPApplication._NH_AudioDevicesDidChange(self, notification)  

        if added_devices:  
            self.output.put('Added audio device(s): %s\n' % ', '.join(sorted(added_devices)))  

        if removed_devices:  
            self.output.put('Removed audio device(s): %s\n' % ', '.join(sorted(removed_devices)))  

        if changed_input_device:  
            self.output.put('Audio input device has been switched to: %s\n' % self.voice_audio_mixer.real_input_device)  

        if changed_output_device:  
            self.output.put('Audio output device has been switched to: %s\n' % self.voice_audio_mixer.real_output_device)  

        if changed_alert_device:  
            self.output.put('Audio alert device has been switched to: %s\n' % self.alert_audio_mixer.real_output_device)  

        self.output.put('Available audio input devices: %s\n' % ', '.join(['None', 'system_default'] + sorted(self.engine.input_devices)))  

        self.output.put('Available audio output devices: %s\n' % ', '.join(['None', 'system_default'] + sorted(self.engine.output_devices)))  

    def _NH_RTPStreamICENegotiationDidFail(self, notification):  

        self.output.put("ICE negotiation failed: %s\n" % notification.data.reason.decode())  

    def _print_new_session(self):  

        session = self.incoming_sessions[0]  

        identity = str(session.remote_identity.uri)  
        if session.remote_identity.display_name:  
            identity = '"%s" <%s>' % (session.remote_identity.display_name, identity)  

        video_streams = [stream for stream in session.proposed_streams if stream.type in ['video']]  
        media_type = 'video' if video_streams else 'audio'  

        self.output.put("Incoming %s session from '%s', do you want to accept? (y/n)\n" % (media_type, identity))  

def parse_handle_call_option(option, opt_str, value, parser, name):  
    try:  

        value = parser.rargs[0]  
    except IndexError:  

        value = 0  
    else:  

        if value == '' or value[0] == '-':  
            value = 0  
        else:  
            try:  

                value = int(value)  
            except ValueError:  

                value = 0  
            else:  

                del parser.rargs[0]  

    setattr(parser.values, name, value)  

if __name__ == '__main__':  

    description = 'This script can sit idle waiting for an incoming audio session, or initiate an outgoing audio session to a SIP address. The program will close the session and quit when Ctrl+D is pressed.'  

    usage = '%prog [options] [user@domain]'  

    parser = OptionParser(usage=usage, description=description)  

    parser.print_usage = parser.print_help  

    parser.add_option('-a', '--account', type='string', dest='account', help='The account name to use for any outgoing traffic. If not supplied, the default account will be used.', metavar='NAME')  
    parser.add_option('-c', '--config-directory', type='string', dest='config_directory', help='The configuration directory to use. This overrides the default location.')  
    parser.add_option('-d', '--playback-dir', type='string', dest='playback_dir', help='Directory with wav files to be played after calling. The destination SIP address is taken from the filename. After playback the call is hangup')  
    parser.add_option('-p', '--enable_playback', action='store_true', dest='enable_playback', default=False, help='Enable polling playback directory for new wavs.')  
    parser.add_option('-l', '--log-register', action='store_true', dest='log_register', default=False, help='Log result of registrations.')  
    parser.add_option('-s', '--trace-sip', action='store_true', dest='trace_sip', default=False, help='Dump the raw contents of incoming and outgoing SIP messages.')  
    parser.add_option('-j', '--trace-pjsip', action='store_true', dest='trace_pjsip', default=False, help='Print PJSIP logging output.')  
    parser.add_option('-r', '--auto-record', action='store_true', dest='auto_record', default=False, help='Automatic recording of voice calls.')  
    parser.add_option('-n', '--trace-notifications', action='store_true', dest='trace_notifications', default=False, help='Print all notifications (disabled by default).')  
    parser.add_option('--disable-ringtone', action='store_true', dest='disable_ringtone', default=False, help='Disable ringtone.')  
    parser.add_option('-g', '--disable-hanguptone', action='store_true', dest='disable_hanguptone', default=False, help='Disable hangup tone.')  
    parser.add_option('-S', '--disable-sound', action='store_true', dest='disable_sound', default=False, help='Disables initializing the sound card.')  

    parser.set_default('auto_answer_interval', None)  

    parser.add_option('--auto-answer', action='callback', callback=parse_handle_call_option, callback_args=('auto_answer_interval',), help='Interval after which to answer an incoming session (disabled by default). If the option is specified but the interval is not, it defaults to 0 (accept the session as soon as it starts ringing).', metavar='[INTERVAL]')  

    parser.add_option('-u', '--auto-answer-uris', type='string', dest='auto_answer_uris', default="", help='Optional list of SIP URIs for which auto-answer is allowed')  

    parser.add_option('-i', '--external-id', type='string', dest='external_id', help='id used for call control from external application')

    parser.add_option('-v', '--spool-dir', type='string', dest='spool_dir', default=None, help='Spool dir for call control from external applications, default is /var/spool/sipclients/sessions')

    parser.add_option('-T', '--target-user', type='string', dest='target_user', default='1002', help='Target user identifier for SIP calls (default: 1002)')
    
    # 添加 SIP 账户配置参数（服务器地址写死在代码中）
    parser.add_option('--sip-username', type='string', dest='sip_username', default='1035', help='SIP username (default: 1035)')
    parser.add_option('--sip-password', type='string', dest='sip_password', default='1234', help='SIP password (default: 1234)')

    parser.add_option('-t', '--enable-default-devices', action='store_true', dest='enable_default_devices', help='Use default audio devices')  

    parser.add_option('-m', '--mute', action='store_true', dest='mute', help='Mute microphone')  

    parser.add_option('-V', '--enable-video', action='store_true', dest='enable_video', default=False, help='Enable video if camera is available')  

    parser.set_default('auto_hangup_interval', None)  

    parser.add_option('--auto-hangup', action='callback', callback=parse_handle_call_option, callback_args=('auto_hangup_interval',), help='Interval after which to hang up an established session (disabled by default). If the option is specified but the interval is not, it defaults to 0 (hangup the session as soon as it connects).', metavar='[INTERVAL]')  

    parser.add_option('-b', '--batch', action='store_true', dest='batch_mode', default=False, help='Run the program in batch mode: reading input from the console is disabled and the option --auto-answer is implied. This is particularly useful when running this script in a non-interactive environment.')  

    parser.add_option('-f', '--play-failure-code', action='store_true', dest='play_failure_code', default=False, help='Play failure code using festival.')  

    parser.add_option('-D', '--daemonize', action='store_true', dest='daemonize', default=False, help='Enable running this program as a deamon.')  

    parser.add_option('-R', '--auto-reconnect', action='store_true', dest='auto_reconnect', default=False, help='Auto reconnect call if disconnected by remote.')  

    options, args = parser.parse_args()  

    target = args[0] if args and not options.auto_answer_uris else None

    sr = SpeechRecognition()

    application = SIPAudioApplication()  
    application.start(target, options)  

    signal.signal(signal.SIGINT, signal.SIG_DFL)  

    application.output.join()  

    sys.exit(0 if application.success else 1)  


