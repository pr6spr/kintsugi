/**
 * The few Telegram Bot API calls the paper bot needs: send (with inline buttons), edit a card's buttons, answer a
 * button press, and long-poll updates. The scanner itself only sends with this token, so the paper bot is the
 * token's only getUpdates consumer (checked 2026-10-16: no webhook, nothing else polling).
 */
export type InlineButton = { text: string; callback_data: string };
export type InlineKeyboard = InlineButton[][];

export interface TgUpdate {
  update_id: number;
  message?: { message_id: number; chat: { id: number }; from?: { id: number }; text?: string };
  callback_query?: { id: string; from: { id: number }; data?: string; message?: { message_id: number; chat: { id: number } } };
}

export class TelegramApi {
  constructor(private readonly token: string, private readonly log: (event: Record<string, unknown>) => void) {}

  /**
   * One Bot API call with up to three attempts. A 429 waits for Telegram's retry_after only when it is short (10 s);
   * longer flood waits are given up rather than blocking the bot. A send that timed out is not repeated: Telegram
   * may have delivered it, and a duplicate card or sale line is worse than a missing one. Error messages never
   * carry the URL, so the token cannot reach a log.
   */
  private async call<T>(method: string, body: Record<string, unknown>, timeoutMs = 15_000, retryTimeouts = true): Promise<T> {
    let lastError: unknown;
    for (let attempt = 0; attempt < 3; attempt++) {
      try {
        const response = await fetch(`https://api.telegram.org/bot${this.token}/${method}`, {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify(body),
          signal: AbortSignal.timeout(timeoutMs),
        });
        const payload = await response.json() as { ok?: boolean; result?: T; description?: string; parameters?: { retry_after?: number } };
        if (payload.ok) return payload.result as T;
        const description = payload.description ?? `HTTP ${response.status}`;
        const retryAfter = payload.parameters?.retry_after ?? 2;
        if (response.status === 429 && attempt < 2 && retryAfter <= 10) { await sleep((retryAfter + 1) * 1000); continue; }
        throw new TelegramRefusal(`${method}: ${description}`, response.status);
      } catch (error) {
        if (error instanceof TelegramRefusal) throw error;
        const timedOut = error instanceof Error && (error.name === 'TimeoutError' || error.name === 'AbortError');
        lastError = new Error(`${method}: ${timedOut ? 'timed out' : error instanceof Error ? error.message : String(error)}`);
        if (timedOut && !retryTimeouts) break;
        if (attempt < 2) await sleep(attempt === 0 ? 1_500 : 4_000);
      }
    }
    throw lastError instanceof Error ? lastError : new Error(String(lastError));
  }

  /** `html` sends Telegram HTML (the panel and the cards); everything else is plain text. */
  async send(chatId: string, text: string, keyboard?: InlineKeyboard, replyTo?: number, html = false): Promise<number> {
    const result = await this.call<{ message_id: number }>('sendMessage', {
      chat_id: chatId, text: html ? text : text.slice(0, 4096), link_preview_options: { is_disabled: true }, ...(html ? { parse_mode: 'HTML' } : {}),
      ...(keyboard ? { reply_markup: { inline_keyboard: keyboard } } : {}),
      ...(replyTo ? { reply_parameters: { message_id: replyTo, allow_sending_without_reply: true } } : {}),
    }, 15_000, false);
    return result.message_id;
  }

  async editText(chatId: string, messageId: number, text: string, keyboard?: InlineKeyboard, html = false): Promise<void> {
    try {
      await this.call('editMessageText', {
        chat_id: chatId, message_id: messageId, text, link_preview_options: { is_disabled: true }, ...(html ? { parse_mode: 'HTML' } : {}),
        ...(keyboard ? { reply_markup: { inline_keyboard: keyboard } } : {}),
      });
    } catch (error) {
      // An edit that changes nothing is refused; that is not a failure.
      if (error instanceof TelegramRefusal && /not modified/i.test(error.message)) return;
      throw error;
    }
  }

  async answer(callbackId: string, text: string): Promise<void> {
    try { await this.call('answerCallbackQuery', { callback_query_id: callbackId, text: text.slice(0, 190) }); } catch (error) { this.log({ type: 'paper-tg-answer-error', error: errorText(error) }); }
  }

  async chatType(chatId: string): Promise<string | undefined> {
    const chat = await this.call<{ type?: string }>('getChat', { chat_id: chatId });
    return chat.type;
  }

  /**
   * The command menu shows only in the owner's chat. This bot token is shared with the scanner (which only sends
   * and has no commands), so the bot-wide lists for every broad scope are cleared and the owner's chat gets the
   * paper commands.
   */
  async scopeCommands(chatId: string, commands: Array<{ command: string; description: string }>): Promise<void> {
    for (const type of ['default', 'all_private_chats', 'all_group_chats', 'all_chat_administrators']) {
      await this.call('deleteMyCommands', { scope: { type } });
    }
    await this.call('setMyCommands', { commands, scope: { type: 'chat', chat_id: Number(chatId) } });
  }

  /** Long poll. Throws on any failure so the caller can back off and report it. */
  async updates(offset: number, timeoutS = 25): Promise<TgUpdate[]> {
    return this.call<TgUpdate[]>('getUpdates', { offset, timeout: timeoutS, allowed_updates: ['message', 'callback_query'] }, (timeoutS + 10) * 1000);
  }
}

export class TelegramRefusal extends Error {
  constructor(message: string, readonly status: number) { super(message); }
}

export function errorText(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

export function sleep(ms: number): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, ms));
}
