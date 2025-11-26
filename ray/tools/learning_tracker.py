#!/usr/bin/env python3
"""
Ray源码学习进度跟踪工具
帮助记录学习进度、笔记和疑问
"""

import json
import os
import datetime
from pathlib import Path

class LearningTracker:
    def __init__(self, data_file="learning_progress.json"):
        self.data_file = data_file
        self.data = self.load_data()
    
    def load_data(self):
        """加载学习数据"""
        if os.path.exists(self.data_file):
            with open(self.data_file, 'r', encoding='utf-8') as f:
                return json.load(f)
        return {
            "start_date": str(datetime.date.today()),
            "components": {},
            "daily_progress": {},
            "questions": [],
            "completed_tasks": []
        }
    
    def save_data(self):
        """保存学习数据"""
        with open(self.data_file, 'w', encoding='utf-8') as f:
            json.dump(self.data, f, indent=2, ensure_ascii=False)
    
    def add_component_study(self, component, files_read, notes, difficulty=1):
        """记录组件学习情况"""
        today = str(datetime.date.today())
        
        if component not in self.data["components"]:
            self.data["components"][component] = {
                "start_date": today,
                "files_read": [],
                "notes": [],
                "difficulty": difficulty,
                "status": "studying"
            }
        
        self.data["components"][component]["files_read"].extend(files_read)
        self.data["components"][component]["notes"].append({
            "date": today,
            "content": notes
        })
        
        self.save_data()
        print(f"✓ 已记录 {component} 的学习进度")
    
    def add_daily_progress(self, tasks_completed, time_spent, notes=""):
        """记录每日学习进度"""
        today = str(datetime.date.today())
        
        self.data["daily_progress"][today] = {
            "tasks_completed": tasks_completed,
            "time_spent_hours": time_spent,
            "notes": notes
        }
        
        self.save_data()
        print(f"✓ 已记录 {today} 的学习进度")
    
    def add_question(self, question, component="general"):
        """添加学习疑问"""
        self.data["questions"].append({
            "date": str(datetime.date.today()),
            "component": component,
            "question": question,
            "resolved": False
        })
        
        self.save_data()
        print(f"✓ 已添加疑问: {question}")
    
    def resolve_question(self, question_id, answer):
        """解决疑问"""
        if 0 <= question_id < len(self.data["questions"]):
            self.data["questions"][question_id]["resolved"] = True
            self.data["questions"][question_id]["answer"] = answer
            self.data["questions"][question_id]["resolved_date"] = str(datetime.date.today())
            self.save_data()
            print(f"✓ 已解决疑问 #{question_id}")
        else:
            print("疑问ID不存在")
    
    def complete_task(self, task_name):
        """标记任务完成"""
        self.data["completed_tasks"].append({
            "task": task_name,
            "date": str(datetime.date.today())
        })
        self.save_data()
        print(f"✓ 任务完成: {task_name}")
    
    def show_progress(self):
        """显示学习进度"""
        print("=== Ray源码学习进度 ===")
        print(f"开始日期: {self.data['start_date']}")
        
        # 计算学习天数
        start_date = datetime.datetime.strptime(self.data['start_date'], '%Y-%m-%d').date()
        days_studying = (datetime.date.today() - start_date).days + 1
        print(f"学习天数: {days_studying} 天")
        
        # 组件学习进度
        print(f"\n=== 组件学习进度 ({len(self.data['components'])} 个组件) ===")
        for component, info in self.data["components"].items():
            status_icon = "✓" if info["status"] == "completed" else "📚"
            difficulty_stars = "⭐" * info["difficulty"]
            print(f"{status_icon} {component} {difficulty_stars}")
            print(f"   文件数: {len(info['files_read'])}, 笔记数: {len(info['notes'])}")
        
        # 每日进度
        total_hours = sum(day.get("time_spent_hours", 0) for day in self.data["daily_progress"].values())
        print(f"\n=== 学习统计 ===")
        print(f"总学习时间: {total_hours:.1f} 小时")
        print(f"平均每日: {total_hours/days_studying:.1f} 小时")
        print(f"完成任务: {len(self.data['completed_tasks'])} 个")
        
        # 未解决的疑问
        unresolved = [q for q in self.data["questions"] if not q["resolved"]]
        if unresolved:
            print(f"\n=== 待解决疑问 ({len(unresolved)} 个) ===")
            for i, q in enumerate(self.data["questions"]):
                if not q["resolved"]:
                    print(f"{i}. [{q['component']}] {q['question']}")
    
    def show_component_details(self, component):
        """显示组件详细学习情况"""
        if component not in self.data["components"]:
            print(f"未找到组件: {component}")
            return
        
        info = self.data["components"][component]
        print(f"=== {component} 学习详情 ===")
        print(f"开始日期: {info['start_date']}")
        print(f"难度等级: {'⭐' * info['difficulty']}")
        print(f"状态: {info['status']}")
        
        print(f"\n已读文件 ({len(info['files_read'])}):")
        for file in info['files_read']:
            print(f"  - {file}")
        
        print(f"\n学习笔记 ({len(info['notes'])}):")
        for note in info['notes']:
            print(f"  [{note['date']}] {note['content']}")
    
    def generate_report(self):
        """生成学习报告"""
        report_file = f"learning_report_{datetime.date.today()}.md"
        
        with open(report_file, 'w', encoding='utf-8') as f:
            f.write("# Ray源码学习报告\n\n")
            f.write(f"生成日期: {datetime.date.today()}\n")
            f.write(f"学习开始: {self.data['start_date']}\n\n")
            
            # 学习统计
            total_hours = sum(day.get("time_spent_hours", 0) for day in self.data["daily_progress"].values())
            f.write("## 学习统计\n\n")
            f.write(f"- 总学习时间: {total_hours:.1f} 小时\n")
            f.write(f"- 学习组件: {len(self.data['components'])} 个\n")
            f.write(f"- 完成任务: {len(self.data['completed_tasks'])} 个\n")
            f.write(f"- 记录疑问: {len(self.data['questions'])} 个\n\n")
            
            # 组件学习详情
            f.write("## 组件学习详情\n\n")
            for component, info in self.data["components"].items():
                f.write(f"### {component}\n\n")
                f.write(f"- 开始日期: {info['start_date']}\n")
                f.write(f"- 难度等级: {'⭐' * info['difficulty']}\n")
                f.write(f"- 已读文件: {len(info['files_read'])} 个\n")
                f.write(f"- 学习笔记: {len(info['notes'])} 条\n\n")
            
            # 疑问列表
            f.write("## 学习疑问\n\n")
            for i, q in enumerate(self.data["questions"]):
                status = "✅" if q["resolved"] else "❓"
                f.write(f"{i+1}. {status} [{q['component']}] {q['question']}\n")
                if q["resolved"]:
                    f.write(f"   **答案**: {q.get('answer', '无')}\n")
                f.write("\n")
        
        print(f"✓ 学习报告已生成: {report_file}")

def main():
    import argparse
    
    parser = argparse.ArgumentParser(description="Ray源码学习进度跟踪工具")
    parser.add_argument("action", choices=[
        "progress", "component", "daily", "question", "resolve", 
        "complete", "report", "details"
    ], help="操作类型")
    
    parser.add_argument("--component", help="组件名称")
    parser.add_argument("--files", nargs="+", help="已读文件列表")
    parser.add_argument("--notes", help="学习笔记")
    parser.add_argument("--difficulty", type=int, default=1, help="难度等级(1-5)")
    parser.add_argument("--tasks", nargs="+", help="完成的任务列表")
    parser.add_argument("--time", type=float, help="学习时间(小时)")
    parser.add_argument("--question", help="疑问内容")
    parser.add_argument("--question-id", type=int, help="疑问ID")
    parser.add_argument("--answer", help="疑问答案")
    parser.add_argument("--task", help="任务名称")
    
    args = parser.parse_args()
    tracker = LearningTracker()
    
    if args.action == "progress":
        tracker.show_progress()
    
    elif args.action == "component":
        if not args.component or not args.files or not args.notes:
            print("需要提供 --component, --files, --notes 参数")
            return
        tracker.add_component_study(args.component, args.files, args.notes, args.difficulty)
    
    elif args.action == "daily":
        if not args.tasks or args.time is None:
            print("需要提供 --tasks 和 --time 参数")
            return
        tracker.add_daily_progress(args.tasks, args.time, args.notes or "")
    
    elif args.action == "question":
        if not args.question:
            print("需要提供 --question 参数")
            return
        tracker.add_question(args.question, args.component or "general")
    
    elif args.action == "resolve":
        if args.question_id is None or not args.answer:
            print("需要提供 --question-id 和 --answer 参数")
            return
        tracker.resolve_question(args.question_id, args.answer)
    
    elif args.action == "complete":
        if not args.task:
            print("需要提供 --task 参数")
            return
        tracker.complete_task(args.task)
    
    elif args.action == "details":
        if not args.component:
            print("需要提供 --component 参数")
            return
        tracker.show_component_details(args.component)
    
    elif args.action == "report":
        tracker.generate_report()

if __name__ == "__main__":
    main()
