# -*- coding: utf-8 -*-

import argparse
import calendar
import datetime
import mimetypes
import os
import runpy
import smtplib
import subprocess
import sys
import tkinter as tk
from email.message import EmailMessage
from tkinter import filedialog, ttk


SCRIPT_NAME = "800G_TRX_TEST.py"
FIXED_BER_SCRIPT_NAME = "800G_Fixed_BER_Test.py"
BER_SYMBOL_ERROR_SCRIPT_NAME = "BER_Symbol_Error_Test.py"
COMBINED_REPORT_SCRIPT_NAME = "Combined Test Report.py"
COMBINED_REPORT_EXTENSION = ".xlsx"
BUTTON_LABEL = os.path.splitext(SCRIPT_NAME)[0]
FIXED_BER_BUTTON_LABEL = os.path.splitext(FIXED_BER_SCRIPT_NAME)[0]
BER_SYMBOL_ERROR_BUTTON_LABEL = os.path.splitext(BER_SYMBOL_ERROR_SCRIPT_NAME)[0]
COMBINED_REPORT_BUTTON_LABEL = os.path.splitext(COMBINED_REPORT_SCRIPT_NAME)[0]
SITE_OPTIONS = [
    ("ATS", "ATS"),
    ("DDMI", "DDMI"),
    ("LT", "LT"),
    ("HT", "HT"),
    ("RT", "RT"),
    ("3T_BER", "3T BER"),
    ("TC_BER", "TC BER"),
]
DEFAULT_LOGIN_ACCOUNT = "xiang_lin@aoi.com.tw"
DEFAULT_LOGIN_PASSWORD = "33eeddcC"
DEFAULT_MAIL_RECIPIENT = "xiang_lin@aoi.com.tw"
OUTLOOK_SMTP_HOST = "smtp.office365.com"
OUTLOOK_SMTP_PORT = 587


def is_frozen() -> bool:
    return getattr(sys, "frozen", False)


def get_base_dir() -> str:
    if is_frozen():
        return os.path.dirname(sys.executable)
    return os.path.dirname(os.path.abspath(__file__))


def resolve_script_path(script_name: str) -> str:
    candidates: list[str] = []
    if is_frozen() and hasattr(sys, "_MEIPASS"):
        candidates.append(os.path.join(sys._MEIPASS, script_name))
    candidates.append(os.path.join(get_base_dir(), script_name))
    candidates.append(os.path.join(os.getcwd(), script_name))
    for candidate in candidates:
        if os.path.exists(candidate):
            return candidate
    return candidates[0]


def run_script_from_cli(script_name: str, forwarded_args: list[str]) -> None:
    script_path = resolve_script_path(script_name)
    if not os.path.exists(script_path):
        searched_locations = []
        if is_frozen() and hasattr(sys, "_MEIPASS"):
            searched_locations.append(os.path.join(sys._MEIPASS, script_name))
        searched_locations.append(os.path.join(get_base_dir(), script_name))
        searched_locations.append(os.path.join(os.getcwd(), script_name))
        locations_text = "\n".join(searched_locations)
        raise FileNotFoundError(
            f"找不到腳本檔案: {script_name}\n"
            "請確認打包時有包含該檔案，或將檔案放在執行檔同一資料夾。\n"
            f"已搜尋路徑:\n{locations_text}"
        )
    sys.argv = [script_path, *forwarded_args]
    runpy.run_path(script_path, run_name="__main__")


def parse_launcher_args() -> tuple[argparse.Namespace, list[str]]:
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--run-script")
    return parser.parse_known_args()


class DatePicker(ttk.Frame):
    def __init__(self, parent: ttk.Frame, value: datetime.date) -> None:
        super().__init__(parent)
        self._value = tk.StringVar(value=value.isoformat())
        self._entry = ttk.Entry(self, textvariable=self._value, width=12, state="readonly")
        self._entry.pack(side="left", fill="x", expand=True)
        self._entry.bind("<Button-1>", self._open_picker)
        self._picker_window: tk.Toplevel | None = None

    @property
    def value(self) -> str:
        return self._value.get()

    def set_value(self, value: datetime.date) -> None:
        self._value.set(value.isoformat())

    def _open_picker(self, _event: tk.Event) -> None:
        if self._picker_window and self._picker_window.winfo_exists():
            self._picker_window.lift()
            return

        today = datetime.date.fromisoformat(self._value.get())
        self._picker_window = tk.Toplevel(self)
        self._picker_window.title("選擇日期")
        self._picker_window.transient(self)
        self._picker_window.resizable(False, False)

        header = ttk.Frame(self._picker_window, padding=(12, 12, 12, 0))
        header.pack(fill="x")

        month_var = tk.IntVar(value=today.month)
        year_var = tk.IntVar(value=today.year)

        def update_calendar() -> None:
            for child in days_frame.winfo_children():
                child.destroy()

            month = month_var.get()
            year = year_var.get()
            month_label.config(text=f"{year} / {month:02d}")
            month_matrix = calendar.monthcalendar(year, month)

            for row_index, week in enumerate(month_matrix):
                for col_index, day in enumerate(week):
                    if day == 0:
                        ttk.Label(days_frame, text=" ").grid(row=row_index, column=col_index, padx=2, pady=2)
                        continue

                    def on_select(selected_day: int = day) -> None:
                        selected_date = datetime.date(year, month, selected_day)
                        self._value.set(selected_date.isoformat())
                        if self._picker_window:
                            self._picker_window.destroy()

                    ttk.Button(
                        days_frame,
                        text=f"{day:02d}",
                        style="Date.TButton",
                        command=on_select,
                    ).grid(row=row_index, column=col_index, padx=2, pady=2, sticky="nsew")

        def go_prev_month() -> None:
            month = month_var.get() - 1
            year = year_var.get()
            if month == 0:
                month = 12
                year -= 1
            month_var.set(month)
            year_var.set(year)
            update_calendar()

        def go_next_month() -> None:
            month = month_var.get() + 1
            year = year_var.get()
            if month == 13:
                month = 1
                year += 1
            month_var.set(month)
            year_var.set(year)
            update_calendar()

        ttk.Button(header, text="◀", width=3, command=go_prev_month).pack(side="left")
        month_label = ttk.Label(header, text="")
        month_label.pack(side="left", expand=True)
        ttk.Button(header, text="▶", width=3, command=go_next_month).pack(side="right")

        weekday_frame = ttk.Frame(self._picker_window, padding=(12, 8, 12, 0))
        weekday_frame.pack(fill="x")
        for index, day_name in enumerate(["日", "一", "二", "三", "四", "五", "六"]):
            ttk.Label(weekday_frame, text=day_name).grid(row=0, column=index, padx=2, pady=2)

        days_frame = ttk.Frame(self._picker_window, padding=(12, 0, 12, 12))
        days_frame.pack()
        for index in range(7):
            days_frame.columnconfigure(index, weight=1)

        update_calendar()

        self._picker_window.grab_set()


def build_ui() -> tk.Tk:
    root = tk.Tk()
    root.title("800G 2FR4 SQL DATA")
    root.geometry("980x700")
    try:
        root.state("zoomed")
    except tk.TclError:
        root.attributes("-zoomed", True)
    root.configure(bg="#f7f7fb")

    style = ttk.Style(root)
    style.theme_use("clam")
    style.configure("Main.TFrame", background="#f7f7fb")
    style.configure("Card.TFrame", background="#ffffff", relief="ridge", borderwidth=1)
    style.configure(
        "Primary.TButton",
        font=("Segoe UI", 9),
        padding=(12, 10),
        relief="raised",
        borderwidth=2,
        background="#f0f2f6",
        foreground="#1f2933",
        bordercolor="#9ca3af",
        lightcolor="#ffffff",
        darkcolor="#a8b0bf",
    )
    style.configure(
        "Secondary.TButton",
        font=("Segoe UI", 9),
        padding=(12, 10),
        relief="raised",
        borderwidth=2,
        background="#f8f9fb",
        foreground="#4b5563",
        bordercolor="#b8c1d1",
        lightcolor="#ffffff",
        darkcolor="#b0b7c4",
    )
    style.map(
        "Primary.TButton",
        background=[("pressed", "#d9dee8"), ("active", "#f7f9fc")],
        relief=[("pressed", "sunken"), ("!pressed", "raised")],
    )
    style.map(
        "Secondary.TButton",
        background=[("pressed", "#e2e7f1"), ("active", "#f3f5f9")],
        relief=[("pressed", "sunken"), ("!pressed", "raised")],
    )
    style.configure("Date.TButton", padding=4)
    style.configure("Title.TLabel", font=("Segoe UI", 12, "bold"), background="#f7f7fb")
    style.configure("Sub.TLabel", font=("Segoe UI", 9), foreground="#555555", background="#f7f7fb")
    style.configure("Status.TLabel", font=("Segoe UI", 9, "italic"), background="#f7f7fb")
    style.configure("Panel.TFrame", background="#ffffff", relief="groove", borderwidth=1)

    main_frame = ttk.Frame(root, padding=24, style="Main.TFrame")
    main_frame.pack(fill="both", expand=True)

    header_frame = ttk.Frame(main_frame, style="Main.TFrame")
    header_frame.pack(fill="x")

    ttk.Label(header_frame, text="800G 2FR4 資料查詢", style="Title.TLabel").pack(anchor="w")
    ttk.Label(header_frame, text="請選擇日期區間後開始查詢", style="Sub.TLabel").pack(anchor="w", pady=(4, 16))

    content_frame = ttk.Frame(main_frame, style="Panel.TFrame", padding=16)
    content_frame.pack(fill="both", expand=True)

    output_dir_var = tk.StringVar()

    def default_output_dir() -> str:
        home_dir = os.path.expanduser("~")
        desktop_dir = os.path.join(home_dir, "Desktop")
        if os.path.isdir(desktop_dir):
            return desktop_dir
        return home_dir

    output_dir_var.set(default_output_dir())

    def select_output_dir() -> None:
        initial_dir = output_dir_var.get() or default_output_dir()
        selected = filedialog.askdirectory(title="選擇輸出資料夾", initialdir=initial_dir)
        if selected:
            output_dir_var.set(selected)

    date_frame = ttk.Frame(content_frame, style="Card.TFrame", padding=(12, 10))
    date_frame.pack(fill="x", pady=(0, 12))

    ttk.Label(date_frame, text="日期", style="Title.TLabel").pack(side="left")

    now = datetime.datetime.now()
    today = now.date()
    start_picker = DatePicker(date_frame, today)
    start_picker.pack(side="left", padx=(12, 8))

    ttk.Label(date_frame, text="~", style="Title.TLabel").pack(side="left")
    end_picker = DatePicker(date_frame, today)
    end_picker.pack(side="left", padx=(8, 0))

    output_dir_label = ttk.Label(date_frame, text="輸出資料夾", style="Title.TLabel")
    output_dir_label.pack(side="left", padx=(16, 6))
    output_dir_entry = ttk.Entry(date_frame, textvariable=output_dir_var, width=28, state="readonly")
    output_dir_entry.pack(side="left", padx=(0, 6))
    output_dir_button = ttk.Button(
        date_frame,
        text="選擇",
        style="Secondary.TButton",
        command=select_output_dir,
    )
    output_dir_button.pack(side="left")

    site_frame = ttk.Frame(content_frame, style="Card.TFrame", padding=(12, 10))
    site_frame.pack(fill="x", pady=(0, 12))

    ttk.Label(site_frame, text="站點", style="Title.TLabel").pack(side="left", padx=(0, 12))
    site_vars = {site_key: tk.BooleanVar(value=True) for site_key, _label in SITE_OPTIONS}
    for site_key, label in SITE_OPTIONS:
        ttk.Checkbutton(
            site_frame,
            text=label,
            variable=site_vars[site_key],
        ).pack(side="left", padx=(0, 10))

    def selected_site_args() -> list[str] | None:
        selected_sites = [site_key for site_key, _label in SITE_OPTIONS if site_vars[site_key].get()]
        if not selected_sites:
            status_var.set("請至少勾選一個站點")
            return None
        return ["--sites", ",".join(selected_sites)]

    status_frame = ttk.Frame(content_frame, style="Card.TFrame", padding=(12, 10))
    status_frame.pack(fill="x")

    status_var = tk.StringVar(value="待機中")
    status_label = ttk.Label(status_frame, textvariable=status_var, style="Status.TLabel")
    status_label.pack(side="left")

    progress = ttk.Progressbar(status_frame, mode="indeterminate")
    progress.pack(side="right", fill="x", expand=True, padx=(16, 0))

    recipient_var = tk.StringVar(value=DEFAULT_MAIL_RECIPIENT)

    schedule_frame = ttk.Frame(content_frame, style="Card.TFrame", padding=(12, 10))
    schedule_frame.pack(fill="x", pady=(16, 0))

    ttk.Label(schedule_frame, text="排程 Combined Report", style="Title.TLabel").pack(anchor="w")
    schedule_controls = ttk.Frame(schedule_frame, style="Card.TFrame")
    schedule_controls.pack(fill="x", pady=(8, 0))

    schedule_hint = ttk.Label(
        schedule_frame,
        text="提示：程式排程在休眠/睡眠時不會觸發，建議需要穩定排程時改用 Windows 工作排程器。",
        style="Sub.TLabel",
        wraplength=680,
        justify="left",
    )
    schedule_hint.pack(anchor="w", pady=(6, 0))

    time_var = tk.StringVar(value=now.strftime("%H:%M"))
    time_entry = ttk.Entry(schedule_controls, textvariable=time_var, width=8)
    time_entry.pack(side="left", padx=(0, 8))

    daily_schedule_var = tk.BooleanVar(value=False)
    mail_schedule_var = tk.BooleanVar(value=False)

    daily_checkbutton = ttk.Checkbutton(
        schedule_controls,
        text="每日",
        variable=daily_schedule_var,
    )
    daily_checkbutton.pack(side="left", padx=(0, 12))

    mail_checkbutton = ttk.Checkbutton(
        schedule_controls,
        text="Mail",
        variable=mail_schedule_var,
    )
    mail_checkbutton.pack(side="left", padx=(0, 12))

    button_refs: list[ttk.Button] = []
    running_process: subprocess.Popen | None = None
    scheduled_job_id: str | None = None
    scheduled_output_path: str | None = None
    scheduled_output_dir: str | None = None
    pending_mail: bool = False
    pending_mail_path: str | None = None

    def set_loading(is_loading: bool) -> None:
        state = "disabled" if is_loading else "normal"
        for btn in button_refs:
            btn.configure(state=state)
        if is_loading:
            status_var.set("查詢中，請稍候…")
            progress.start(10)
        else:
            status_var.set("待機中")
            progress.stop()

    def check_process() -> None:
        nonlocal running_process, pending_mail, pending_mail_path
        if running_process is None:
            return
        if running_process.poll() is None:
            root.after(500, check_process)
            return
        running_process = None
        set_loading(False)
        if pending_mail:
            pending_mail = False
            mail_path = pending_mail_path
            pending_mail_path = None
            if mail_path and os.path.isfile(mail_path):
                subject = f"Combined Report {format_date_range(start_picker.value, end_picker.value)}"
                body = "請參考附件 Combined Report。"
                recipient = recipient_var.get().strip() or DEFAULT_MAIL_RECIPIENT
                if send_outlook_email(recipient, subject, body, mail_path):
                    status_var.set("已寄送 Outlook 郵件")
            else:
                status_var.set("找不到郵件附件，無法寄送 Outlook 郵件")

    def format_date_range(start_date: str, end_date: str) -> str:
        if start_date == end_date:
            return start_date
        return f"{start_date}_{end_date}"

    def build_combined_default_output_path(output_dir: str | None = None) -> str:
        base_name = os.path.splitext(COMBINED_REPORT_SCRIPT_NAME)[0]
        date_range = format_date_range(start_picker.value, end_picker.value)
        filename = f"{base_name}_{date_range}{COMBINED_REPORT_EXTENSION}"
        target_dir = output_dir or get_base_dir()
        return os.path.join(target_dir, filename)

    def ensure_unique_output_path(path: str) -> str:
        if not os.path.exists(path):
            return path
        root, ext = os.path.splitext(path)
        counter = 1
        while True:
            candidate = f"{root}_{counter}{ext}"
            if not os.path.exists(candidate):
                return candidate
            counter += 1

    def build_unique_combined_output_path(output_dir: str | None = None) -> str:
        output_path = build_combined_default_output_path(output_dir)
        return ensure_unique_output_path(output_path)

    def sync_date_pickers_to_today() -> None:
        today_date = datetime.date.today()
        start_picker.set_value(today_date)
        end_picker.set_value(today_date)

    def resolve_output_dir() -> str | None:
        output_dir = output_dir_var.get().strip() or default_output_dir()
        output_dir = os.path.expanduser(output_dir)
        if not os.path.isabs(output_dir):
            output_dir = os.path.abspath(output_dir)
        try:
            os.makedirs(output_dir, exist_ok=True)
        except OSError:
            status_var.set("輸出資料夾無法建立，請重新選擇")
            return None
        output_dir_var.set(output_dir)
        return output_dir

    def run_report(script_name: str, extra_args: list[str] | None = None) -> None:
        nonlocal running_process
        if running_process is not None:
            return
        base_dir = get_base_dir()
        args = ["--start-date", start_picker.value, "--end-date", end_picker.value]
        if extra_args:
            args.extend(extra_args)
        if is_frozen():
            running_process = subprocess.Popen(
                [sys.executable, "--run-script", script_name, *args],
                cwd=base_dir,
            )
        else:
            script_path = os.path.join(base_dir, script_name)
            running_process = subprocess.Popen(
                [sys.executable, script_path, *args],
                cwd=base_dir,
            )
        set_loading(True)
        check_process()

    def send_outlook_email(recipient: str, subject: str, body: str, attachment_path: str | None) -> bool:
        try:
            message = EmailMessage()
            message["Subject"] = subject
            message["From"] = DEFAULT_LOGIN_ACCOUNT
            message["To"] = recipient
            message.set_content(body)
            if attachment_path:
                mime_type, _ = mimetypes.guess_type(attachment_path)
                if mime_type:
                    maintype, subtype = mime_type.split("/", 1)
                else:
                    maintype, subtype = "application", "octet-stream"
                with open(attachment_path, "rb") as attachment:
                    message.add_attachment(
                        attachment.read(),
                        maintype=maintype,
                        subtype=subtype,
                        filename=os.path.basename(attachment_path),
                    )

            with smtplib.SMTP(OUTLOOK_SMTP_HOST, OUTLOOK_SMTP_PORT) as server:
                server.ehlo()
                server.starttls()
                server.ehlo()
                server.login(DEFAULT_LOGIN_ACCOUNT, DEFAULT_LOGIN_PASSWORD)
                server.send_message(message)
            return True
        except smtplib.SMTPAuthenticationError as exc:
            error_text = str(exc)
            if "SmtpClientAuthentication is disabled" in error_text or "5.7.139" in error_text:
                status_var.set(
                    "Outlook 寄信失敗：此租戶已停用 SMTP AUTH，請啟用後再試（https://aka.ms/smtp_auth_disabled）。"
                )
            else:
                status_var.set(f"Outlook 寄信失敗: {exc}")
            return False
        except Exception as exc:
            status_var.set(f"Outlook 寄信失敗: {exc}")
            return False

    def run_trx_test() -> None:
        output_dir = resolve_output_dir()
        if not output_dir:
            return
        run_report(SCRIPT_NAME, ["--output-dir", output_dir])

    def run_fixed_ber_test() -> None:
        output_dir = resolve_output_dir()
        if not output_dir:
            return
        run_report(FIXED_BER_SCRIPT_NAME, ["--output-dir", output_dir])

    def run_ber_symbol_error_test() -> None:
        output_dir = resolve_output_dir()
        if not output_dir:
            return
        run_report(BER_SYMBOL_ERROR_SCRIPT_NAME, ["--output-dir", output_dir])

    def run_combined_report() -> None:
        nonlocal pending_mail, pending_mail_path
        output_dir = resolve_output_dir()
        if not output_dir:
            return
        site_args = selected_site_args()
        if site_args is None:
            return
        output_path = build_unique_combined_output_path(output_dir)
        if mail_schedule_var.get():
            pending_mail = True
            pending_mail_path = output_path
        run_report(COMBINED_REPORT_SCRIPT_NAME, ["--output-path", output_path, *site_args])

    def cancel_schedule() -> None:
        nonlocal scheduled_job_id, scheduled_output_path, scheduled_output_dir
        if scheduled_job_id:
            root.after_cancel(scheduled_job_id)
            scheduled_job_id = None
            scheduled_output_path = None
            scheduled_output_dir = None
            status_var.set("已取消排程")

    def next_daily_run(schedule_time: datetime.time) -> datetime.datetime:
        now = datetime.datetime.now()
        candidate = now.replace(
            hour=schedule_time.hour,
            minute=schedule_time.minute,
            second=0,
            microsecond=0,
        )
        if candidate <= now:
            candidate += datetime.timedelta(days=1)
        return candidate

    def schedule_combined_report() -> None:
        nonlocal scheduled_job_id, scheduled_output_path, scheduled_output_dir, pending_mail, pending_mail_path
        if running_process is not None:
            status_var.set("查詢中，請稍候…")
            return

        site_args = selected_site_args()
        if site_args is None:
            return

        output_dir = resolve_output_dir()
        if not output_dir:
            return
        scheduled_output_dir = output_dir
        scheduled_output_path = build_unique_combined_output_path(output_dir)

        try:
            schedule_time = datetime.datetime.strptime(time_var.get().strip(), "%H:%M").time()
        except ValueError:
            status_var.set("時間格式需為 HH:MM")
            return

        if daily_schedule_var.get():
            scheduled_at = next_daily_run(schedule_time)
        else:
            schedule_date = datetime.date.today()
            scheduled_at = datetime.datetime.combine(schedule_date, schedule_time)
            if scheduled_at <= datetime.datetime.now():
                status_var.set("排程時間需晚於現在")
                return

        if scheduled_job_id:
            root.after_cancel(scheduled_job_id)

        delay_ms = int((scheduled_at - datetime.datetime.now()).total_seconds() * 1000)
        def run_scheduled() -> None:
            nonlocal scheduled_job_id, scheduled_output_path, pending_mail, pending_mail_path
            scheduled_job_id = None
            if daily_schedule_var.get() and scheduled_output_dir:
                sync_date_pickers_to_today()
                scheduled_output_path = build_unique_combined_output_path(scheduled_output_dir)
            if not scheduled_output_path:
                status_var.set("找不到排程輸出路徑")
                return
            if mail_schedule_var.get():
                pending_mail = True
                pending_mail_path = scheduled_output_path
            run_report(COMBINED_REPORT_SCRIPT_NAME, ["--output-path", scheduled_output_path, *site_args])
            if daily_schedule_var.get():
                next_run = next_daily_run(schedule_time)
                scheduled_job_id = root.after(
                    int((next_run - datetime.datetime.now()).total_seconds() * 1000),
                    run_scheduled,
                )
                status_var.set(f"每日排程：下一次 {next_run:%Y-%m-%d %H:%M} 執行 Combined Report")
                return

        scheduled_job_id = root.after(delay_ms, run_scheduled)
        if daily_schedule_var.get():
            status_var.set(f"每日排程：下一次 {scheduled_at:%Y-%m-%d %H:%M} 執行 Combined Report")
        else:
            status_var.set(f"已排程 {scheduled_at:%Y-%m-%d %H:%M} 執行 Combined Report")

    schedule_button = ttk.Button(
        schedule_controls,
        text="排程執行",
        style="Secondary.TButton",
        command=schedule_combined_report,
    )
    schedule_button.pack(side="left", padx=(0, 8))

    cancel_schedule_button = ttk.Button(
        schedule_controls,
        text="取消排程",
        style="Secondary.TButton",
        command=cancel_schedule,
    )
    cancel_schedule_button.pack(side="left")

    combined_report_button = ttk.Button(
        schedule_controls,
        text=COMBINED_REPORT_BUTTON_LABEL,
        command=run_combined_report,
        style="Primary.TButton",
    )
    combined_report_button.pack(side="left", padx=(12, 0))
    button_refs.append(combined_report_button)
    button_refs.extend([schedule_button, cancel_schedule_button])

    return root


if __name__ == "__main__":
    launch_args, remaining_args = parse_launcher_args()
    if launch_args.run_script:
        run_script_from_cli(launch_args.run_script, remaining_args)
    else:
        app = build_ui()
        app.mainloop()
