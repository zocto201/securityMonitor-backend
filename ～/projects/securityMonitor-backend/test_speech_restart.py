#!/usr/bin/env python3
"""
测试语音识别重启功能
"""

import time
import sys
import os

# 添加当前目录到Python路径
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from SpeechRecognition import SpeechRecognition

def test_speech_restart():
    print("🧪 开始测试语音识别重启功能")
    
    # 创建语音识别实例
    sr = SpeechRecognition()
    
    try:
        # 测试1: 启动语音识别
        print("\n📝 测试1: 启动语音识别")
        sr.start()
        time.sleep(3)
        
        if sr.status():
            print("✅ 语音识别启动成功")
        else:
            print("❌ 语音识别启动失败")
            return False
        
        # 测试2: 停止语音识别
        print("\n📝 测试2: 停止语音识别")
        sr.stop()
        time.sleep(2)
        
        if not sr.status():
            print("✅ 语音识别停止成功")
        else:
            print("❌ 语音识别停止失败")
            return False
        
        # 测试3: 重新启动语音识别
        print("\n📝 测试3: 重新启动语音识别")
        sr.start()
        time.sleep(3)
        
        if sr.status():
            print("✅ 语音识别重启成功")
        else:
            print("❌ 语音识别重启失败")
            return False
        
        # 测试4: 模拟报警状态设置和重置
        print("\n📝 测试4: 测试报警状态管理")
        
        # 设置报警状态
        sr.shared_value.value = 1
        print(f"设置报警状态为: {sr.get_alarm_status()}")
        
        # 重置报警状态
        sr.reset_alarm_status()
        print(f"重置后报警状态为: {sr.get_alarm_status()}")
        
        if sr.get_alarm_status() == 0:
            print("✅ 报警状态管理正常")
        else:
            print("❌ 报警状态管理异常")
            return False
        
        # 测试5: 模拟SIP挂断后的重启流程
        print("\n📝 测试5: 模拟SIP挂断后的重启流程")
        
        # 设置报警状态（模拟检测到关键词）
        sr.shared_value.value = 1
        print("模拟检测到报警关键词，设置报警状态为1")
        
        # 模拟SIP会话结束后的重启流程
        print("模拟SIP会话结束，开始重启流程...")
        
        # 重置报警状态
        old_status = sr.get_alarm_status()
        sr.reset_alarm_status()
        print(f"报警状态从 {old_status} 重置为 {sr.get_alarm_status()}")
        
        # 停止语音识别
        if sr.status():
            print("停止当前语音识别服务")
            sr.stop()
            time.sleep(3)  # 等待音频资源释放
        
        # 确保共享值被重置
        sr.shared_value.value = 0
        print("共享值已重置为0")
        
        # 添加延迟
        time.sleep(2)
        
        # 重新启动语音识别
        print("重新启动语音识别服务")
        sr.start()
        
        # 验证启动
        time.sleep(2)
        if sr.status():
            print("✅ SIP挂断后语音识别重启成功")
        else:
            print("❌ SIP挂断后语音识别重启失败")
            return False
        
        print("\n🎉 所有测试通过！语音识别重启功能正常")
        return True
        
    except Exception as e:
        print(f"❌ 测试过程中出现异常: {e}")
        return False
    
    finally:
        # 清理：停止语音识别
        try:
            if sr.status():
                sr.stop()
                print("🧹 测试结束，已停止语音识别")
        except:
            pass

if __name__ == '__main__':
    success = test_speech_restart()
    if success:
        print("\n✅ 测试结果: 语音识别重启功能正常")
        sys.exit(0)
    else:
        print("\n❌ 测试结果: 语音识别重启功能异常")
        sys.exit(1)