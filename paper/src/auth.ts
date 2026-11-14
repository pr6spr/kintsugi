/**
 * The paper bot listens to one person. An update counts only when it comes from the owner's user id AND from the
 * owner's private chat with the bot: a message in a group the bot sits in (the alert supergroup), a channel post,
 * another person's DM, or another person's press on a card's button is dropped without any reply, so the bot
 * never reveals itself to anyone else. Telegram cannot stop strangers from writing to a bot; it can only be
 * ignored, which is what this does.
 */
import type { TgUpdate } from './telegram.js';

export type Accepted =
  | { kind: 'message'; text: string; messageId: number }
  | { kind: 'callback'; id: string; data: string; messageId: number | null };

export function acceptUpdate(update: TgUpdate, ownerId: number): Accepted | undefined {
  const message = update.message;
  if (message) {
    if (message.from?.id !== ownerId || message.chat.id !== ownerId) return undefined;
    return { kind: 'message', text: message.text ?? '', messageId: message.message_id };
  }
  const callback = update.callback_query;
  if (callback) {
    if (callback.from.id !== ownerId) return undefined;
    // A button on a message outside the owner's chat (none should exist) is not honoured either.
    if (callback.message && callback.message.chat.id !== ownerId) return undefined;
    return { kind: 'callback', id: callback.id, data: callback.data ?? '', messageId: callback.message?.message_id ?? null };
  }
  return undefined;
}
