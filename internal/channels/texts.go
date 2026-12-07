package channels

import (
	"context"
	"fmt"
	"strings"

	"github.com/google/uuid"
)

// texts are the service messages of the bots and letters (the user's
// language when known, otherwise the language of the account).
var texts = map[string]map[string]string{
	"en": {
		"tg.send_key":         "Send me your personal Nabu key to link this Telegram account. Get it in Nabu: %s → Telegram → Get key.",
		"tg.wrong_key":        "The key is not valid. Check it or reissue it in Nabu → Connections → Telegram.",
		"tg.blocked":          "Too many wrong keys. Try again in an hour.",
		"tg.bound":            "Telegram is linked to your Nabu account. Write to your agent here.",
		"tg.unbound":          "This Telegram account was unlinked from Nabu: another account was linked to the same user.",
		"tg.ready":            "You are linked. Write to your agent here.",
		"tg.not_delivered":    "The message could not be delivered to the agent, try again later.",
		"tg.too_large":        "The file is too large for Nabu.",
		"channel.unavailable": "The channel is not available for your account. Contact your administrator.",
		"group.not_linked":    "Only a Nabu user with access to this channel can add the bot. Link your account in a private chat with the bot first. Leaving the group.",
		"group.disabled":      "Group chats are switched off for this channel in Nabu. Leaving the group.",
		"group.unavailable":   "The channel is not available for your Nabu account. Leaving the group.",
		"group.welcome":       "Hello! I am the group agent of this chat. Mention me or reply to my message to ask something. Owner: %s.",
		"group.not_member":    "I answer only participants with a Nabu account and access to this channel.",
		"group.inactive":      "The group agent is switched off.",
		"mail.unavailable":    "The channel is not available for your account. Contact your administrator.",
		"mail.open":           "Open the conversation in Nabu",
		"mail.confirm":        "Confirm in Nabu",
		"mail.more_files":     "More files are in the conversation in Nabu:",
		// FTR.NAB.CHAT-0001 R6, R21: the commands of the conversation and voice messages
		"cmd.reset":             "— Context reset —",
		"cmd.compacted":         "— Context compacted: %s → %s tokens —",
		"cmd.compact_failed":    "The context could not be compacted: %s",
		"cmd.busy":              "Wait for the answer or stop it.",
		"cmd.too_short":         "The context is already short.",
		"cmd.skills":            "Your skills (call one with /skill <name> <task>):",
		"cmd.no_skills":         "No skills are available to you. Connect skills in Nabu → Connections.",
		"cmd.skill_unavailable": "The skill %s is not available.",
		"cmd.model":             "— Model: %s —",
		"cmd.help":              "Commands:",
		"voice.failed":          "The voice message could not be recognized — send it as text.",
		"voice.no_words":        "Nothing was recognized — hold the microphone and speak, then stop.",
		// FTR.NAB.CHAT-0004 R4, R11: the queue and the stop of an answer
		"queue_full":         "The queue is full: I am still answering your earlier messages. Write again when I answer.",
		"cmd.stopped":        "Stopped.",
		"cmd.not_running":    "I am not writing anything now.",
		"cmd.stop_forbidden": "Only the one it is addressed to can stop the answer.",
		"answer.stopped":     "(stopped)",
		"answer.stalled":     "The agent was stopped: it kept repeating the same action with no result.",
		"cmd.stop_failed":    "The answer could not be stopped, try again.",
	},
	"ru": {
		"tg.send_key":           "Пришлите личный ключ Nabu, чтобы привязать этот аккаунт Telegram. Ключ выдаётся в Nabu: %s → Telegram → «Получить ключ».",
		"tg.wrong_key":          "Ключ не подходит. Проверьте его или перевыпустите в Nabu → «Подключения» → Telegram.",
		"tg.blocked":            "Слишком много неверных ключей. Попробуйте через час.",
		"tg.bound":              "Telegram привязан к вашей учётной записи Nabu. Пишите агенту здесь.",
		"tg.unbound":            "Этот аккаунт Telegram отвязан от Nabu: к той же учётной записи привязан другой аккаунт.",
		"tg.ready":              "Аккаунт привязан. Пишите агенту здесь.",
		"tg.not_delivered":      "Сообщение не удалось передать агенту, попробуйте позже.",
		"tg.too_large":          "Файл слишком большой для Nabu.",
		"channel.unavailable":   "Канал недоступен для вашей учётной записи, обратитесь к администратору.",
		"group.not_linked":      "Добавить бота может только пользователь Nabu с доступом к этому каналу. Сначала привяжите аккаунт в личном чате с ботом. Выхожу из группы.",
		"group.disabled":        "Групповые чаты выключены для этого канала в Nabu. Выхожу из группы.",
		"group.unavailable":     "Канал недоступен для вашей учётной записи Nabu. Выхожу из группы.",
		"group.welcome":         "Здравствуйте! Я групповой агент этого чата. Упомяните меня или ответьте на моё сообщение, чтобы спросить. Владелец: %s.",
		"group.not_member":      "Я отвечаю только участникам с учётной записью Nabu и доступом к этому каналу.",
		"group.inactive":        "Групповой агент отключён.",
		"mail.unavailable":      "Канал недоступен для вашей учётной записи, обратитесь к администратору.",
		"mail.open":             "Открыть разговор в Nabu",
		"mail.confirm":          "Подтвердить в Nabu",
		"mail.more_files":       "Остальные файлы — в разговоре в Nabu:",
		"cmd.reset":             "— Контекст сброшен —",
		"cmd.compacted":         "— Контекст сжат: %s → %s токенов —",
		"cmd.compact_failed":    "Не удалось сжать контекст: %s",
		"cmd.busy":              "Дождитесь ответа или остановите его.",
		"cmd.too_short":         "Контекст и так короткий.",
		"cmd.skills":            "Ваши скиллы (вызов: /skill <имя> <задача>):",
		"cmd.no_skills":         "Вам не доступен ни один скилл. Подключите скиллы в Nabu → «Подключения».",
		"cmd.skill_unavailable": "Скилл %s недоступен.",
		"cmd.model":             "— Модель: %s —",
		"cmd.help":              "Команды:",
		"voice.failed":          "Не удалось распознать голосовое — отправьте текстом.",
		"voice.no_words":        "Ничего не распознано — говорите ближе к микрофону и нажмите стоп.",
		"queue_full":            "Очередь заполнена: я ещё отвечаю на прошлые сообщения. Напишите, когда я отвечу.",
		"cmd.stopped":           "Остановил.",
		"cmd.not_running":       "Сейчас я ничего не пишу.",
		"cmd.stop_forbidden":    "Остановить ответ может только тот, кому он адресован.",
		"answer.stopped":        "(остановлено)",
		"answer.stalled":        "Агент остановлен: он повторял одно и то же действие без результата.",
		"cmd.stop_failed":       "Не удалось остановить ответ, попробуйте ещё раз.",
	},
}

// language is the key of the text tables: "ru" for Russian, "en" otherwise.
func language(lang string) string {
	if strings.HasPrefix(strings.ToLower(lang), "ru") {
		return "ru"
	}
	return "en"
}

// T returns a service text in the language (ru for ru, en otherwise).
func T(lang, key string, args ...any) string {
	t, ok := texts[language(lang)][key]
	if !ok {
		t = texts["en"][key]
	}
	if len(args) > 0 {
		return fmt.Sprintf(t, args...)
	}
	return t
}

// command is a command of the conversation in a messenger (FTR.NAB.CHAT-0001 R6):
// a row of the menu of the Telegram bot and of the answer of /help.
type command struct{ name, description string }

// commands are the commands of the conversation by language (every language of
// the text tables): the one list of the menu of the bot and of the answer of
// /help. It does not depend on the access of a user: /skills tells a user
// without skills where to connect them.
var commands = map[string][]command{
	"en": {{"new", "Start with a clean context"}, {"compact", "Compact the context"}, {"skills", "My skills"},
		{"skill", "Call a skill: /skill <name> <task>"}, {"stop", "Stop the answer"}, {"help", "The list of commands"}},
	"ru": {{"new", "Начать с чистого контекста"}, {"compact", "Сжать контекст"}, {"skills", "Мои скиллы"},
		{"skill", "Вызвать скилл: /skill <имя> <задача>"}, {"stop", "Остановить ответ"}, {"help", "Список команд"}},
}

// commandList returns the commands of the conversation in the language.
func commandList(lang string) []command { return commands[language(lang)] }

// Help is the answer of /start and /help: every command available to the user,
// each on its line (FTR.NAB.CHAT-0001 R6).
func Help(lang string) string {
	var b strings.Builder
	b.WriteString(T(lang, "cmd.help"))
	for _, c := range commandList(lang) {
		b.WriteString("\n/" + c.name + " — " + c.description)
	}
	return b.String()
}

// HelpMarkdown is Help for a channel that renders Markdown (VK Teams): a single
// newline there is a space, so every line ends with a hard break — otherwise
// the commands come in one line (FTR.NAB.CHAT-0001 R6).
func HelpMarkdown(lang string) string {
	return strings.ReplaceAll(Help(lang), "\n", "\\\n")
}

// ─── group agents (R16–R17) ─────────────────────────────────────────

// GroupEvent is the bot added to a group.
type GroupEvent struct {
	Channel, ChatID, Title string
	// AdderID is the Nabu user who added the bot (uuid.Nil — not linked).
	AdderID  uuid.UUID
	Members  int
	Language string
}

// GroupMessage is an address to the bot in a group.
type GroupMessage struct {
	Channel, ChatID, Title string
	// AuthorID is the Nabu user of the author (uuid.Nil — unknown).
	AuthorID   uuid.UUID
	AuthorName string
	Text       string
	// Quote is the quoted message (stored with the address).
	Quote    string
	Language string
}

// Groups is the group agents slice.
type Groups interface {
	// Added creates or reactivates the group agent; false — the bot leaves
	// with the message.
	Added(ctx context.Context, ev GroupEvent) (message string, ok bool)
	Removed(ctx context.Context, channel, chatID string)
	// Message passes an address to the agent; a non-empty reply is a refusal.
	Message(ctx context.Context, m GroupMessage) (reply string)
}
