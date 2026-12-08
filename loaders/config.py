import os
from dotenv import load_dotenv
from datetime import date, datetime
from zoneinfo import ZoneInfo
from dataclasses import dataclass

load_dotenv()


@dataclass(frozen=True)
class HistoryConfig:
    start_date: date  # Начальная дата истории
    lookback_days: int  # Размер окна перекрытия


def get_history_config() -> HistoryConfig:
    history_start_dt_var_name = "HISTORY_START_DATE"
    history_lookback_days_var_name = "HISTORY_LOOKBACK_DAYS"
    try:
        history_start_dt = date.fromisoformat(os.environ[history_start_dt_var_name])
    except KeyError:
        raise KeyError(
            f"Переменная {history_start_dt_var_name} отсутствует в .env -> Добавь её!"
        )
    except ValueError:
        raise EnvironmentError(
            f'Переменная {history_start_dt_var_name} задана неверно. Ожидаю ГГГГ-ММ-ДД {history_start_dt_var_name}="{os.environ[history_start_dt_var_name]}".'
        )

    try:
        history_lookbk_days = int(os.environ[history_lookback_days_var_name])
    except KeyError:
        raise KeyError(
            f"Переменная {history_lookback_days_var_name} отсутствует в .env -> Добавь её!"
        )
    except ValueError:
        raise EnvironmentError(
            f'Формат переменной окружения {history_lookback_days_var_name} задан не верно. Ожидаю целое число. {history_lookback_days_var_name}="{os.environ[history_lookback_days_var_name]}"'
        )
    if history_start_dt > datetime.now(ZoneInfo("Europe/Moscow")).date():
        raise ValueError("Дата начала истории не может быть позже текущей даты МСК")
    if history_lookbk_days < 0:
        raise ValueError(
            "Размер окна перекрытия загрузки дневной истории не может быть меньше нуля."
        )
    return HistoryConfig(history_start_dt, history_lookbk_days)


if __name__ == "__main__":
    get_history_config()
