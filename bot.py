import discord
import asyncio
import feedparser
import httpx
import os
import json
from datetime import datetime, timezone
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger

# ── 環境変数 ──────────────────────────────────────────
DISCORD_TOKEN    = os.environ["DISCORD_TOKEN"]
CLAUDE_API_KEY   = os.environ["CLAUDE_API_KEY"]
STANDFM_RSS      = "https://stand.fm/rss/67b088c92bbf21b8e5ca8031"

# チャンネルID
CH_YUUPON09      = int(os.environ["CH_YUUPON09"])       # x_yuupon09_daily_post
CH_CHEERMIND     = int(os.environ.get("CH_CHEERMIND", "0"))  # 後で追加
CH_SUUHINONANA   = int(os.environ["CH_SUUHINONANA"])    # threads_suuhinonana_daily_post

# 数秘のなな 投稿ストック（21本）
NANA_POSTS = [
    """これ知ってる人、少なすぎる！

数秘術の数字で声かけを変えるだけで
子育てがびっくりするくらい楽になるよ！

1番の子：自分で決めさせると動く！
2番の子：「一緒にやろう」の一言で変わる！
3番の子：楽しそうに見せたら勝手に乗ってくる！
4番の子：手順を先に教えると一気に安心する！
5番の子：理由を話すと納得して動く！

子どもの生年月日からわかるよ。
保存しといて！""",

    """「何度言ってもわからない子」なんていない。

数字が違うだけ、これだけ。

数秘術1番の子は言葉より先に
動いて見せると伝わる！
数秘術2番の子は「一緒にやろう」で
別人みたいに動く！

子どもに取扱説明書があるとしたら
生年月日がそれだよ。

これ知ってたら子育て変わってたな、絶対！""",

    """数秘術を知る前と後で、子育てが別物になった。

正直、接し方を変えただけ。
でも3日で子どもの反応が変わった！

「この子なんでわかってくれないんだろう」が
「そういう数字だったんだ！」に変わる瞬間がある。

あなたの子どもの数秘の数字、知りたくない？""",

    """知らずに言ってたかもしれないやつ！
数秘術の数字別、子どもが一番傷つく言葉。

1番：「みんなはできてるのに」
2番：「そんなことで泣かないで」
3番：「ちゃんとしなさい」
4番：「もっと自由にやっていいよ」
6番：「自分のことだけ考えて」

悪気ゼロで言ってたのめちゃくちゃわかる！
でも数字を知ってからは変えられるよ！""",

    """子育てがしんどいの、あなたのせいじゃないよ！

数秘術でいうと
親と子の数字の組み合わせが合ってないだけ。

親が6番で子が1番だと
「なんでこんなに反抗するの！」ってなりがち。

でもそれって相性の話だから
数字を知るだけでびっくりするくらい楽になる！

相性を知るって、こんなに大事だったんだ！""",

    """「毎日ちゃんとしなきゃって思うのに
全然できなくて自己嫌悪する」って
ママ友から相談されることが多い。

数秘術でいうと
3番のママは「ちゃんと」が一番苦手な数字！

苦手なことを毎日課してたら
そりゃしんどいよね、当たり前じゃん！

得意なことで育てていい。
あなたの数字を知ると、理由がわかるよ！""",

    """保存して子どもの数字で試してほしい！
数秘術でわかる「やる気スイッチ」の入れ方。

1番：自分で決めさせる
3番：楽しそうに見せる
5番：なぜかを先に話す
7番：一人でやる時間をあげる
8番：頑張ったら何があるかを伝える

これ知ってるか知らないかで
毎日の子育てが全然変わるよ！""",

    """「褒めて育てる」って
全員に効くわけじゃないの、知ってた？

数秘術でいうと
4番の子は褒めより「ちゃんと見てもらえてる」が大事！

「よくできたね」より
「毎日コツコツやってるの、見てるよ」が
10倍響く！

褒め方をちょっと変えるだけで
子どもの顔が変わるよ！""",

    """「なんで私だけこんなにしんどいんだろう」って
思ってるママ、絶対いると思う！

数秘術でいうと
2番のママは一人で抱え込むのが一番しんどい数字。

「頼ること」が才能だって知ってから
子育てがびっくりするくらい軽くなったって話、聞いた！

あなたの数秘の数字を知ると
しんどかった理由がわかるよ！""",

    """これ知っておくだけで全然違う！
数秘術でわかる「勉強のやる気」の引き出し方。

1番：競争させると燃える
3番：楽しい雰囲気を作ると乗ってくる
4番：ルーティンにすると継続できる
6番：「誰かのためになる」と伝えると動く
9番：意味や目的を説明すると動き出す

子どもの数字、調べてみて！""",

    """「怒らないようにしよう」って頑張ってるのに
また怒っちゃった、って落ち込むママへ。

数秘術でいうと
1番のママは「自分ルール」が崩れると
かなりイライラしやすい数字！

怒りっぽいんじゃなくて
そういう数字なだけだよ。

自分を責めなくていい。
数字を知るだけで、楽になれる！""",

    """「うちの子、友達と全然うまくいかなくて」って
相談してくれたママがいた。

数秘術の数字を聞いたら納得！
その子は7番。
一人の時間が必要なタイプで
グループ行動が正直しんどい数字だった。

「コミュ力がない」んじゃなくて
そういう数字なだけ！

知ってあげるだけで
子どもがすごく楽になるよ！""",

    """保存して夫婦で確認してほしい！
数秘術でわかる「夫婦の相性」あるある。

1番×2番：リードしたい×支えたい、実はベスト
3番×4番：自由×ルール重視でぶつかりがち
5番×6番：冒険したい×安定したい、正反対
8番×2番：強引に見えるけど実は最強コンビ

相性を知るだけで
「なんでわかってくれないの」が減るよ！""",

    """「片付けができない子」って悩んでるママへ。

数秘術でいうと
3番と5番の子は片付けが世界一苦手な数字！

怠けてるんじゃなくて
脳の仕組みが違うだけ。

「片付けなさい！」より
「ここに入れるだけでいい」の方が
10倍うまくいくよ！""",

    """「旦那と子育ての方針が全然合わなくて」って
悩んでるママ、めちゃくちゃ多い！

数秘術でいうと
方針がぶつかりやすい数字の組み合わせがある。

知ってるだけで
「あ、この人はそういう数字だから」って
受け流せるようになるよ！

ちなみに一番ぶつかりやすいのは
1番×6番の組み合わせ。

心当たりある人、コメントで教えて！""",

    """子どもの数秘の数字、調べたことある？

生年月日の数字を全部足して
1桁になるまで足し続けるだけ！

例：2020年5月3日生まれなら
2+0+2+0+5+3＝12→1+2＝3番

3番の子は「楽しい」が一番のやる気スイッチ！

まずは子どもの数字を出してみて！
コメントで教えてくれたら解説するよ！""",

    """「うちの子、何やっても続かない」って
悩んでるママへ。

数秘術でいうと
5番の子は「飽き性」が才能の裏返し！

続かないんじゃなくて
いろんなことに興味が持てる数字なだけ。

「また飽きた」じゃなくて
「また新しいこと見つけたね」に変えてみて！

言葉を変えるだけで子どもが変わるよ！""",

    """「子どもが学校行きたくないって言い出した」って
震えながら連絡してきたママ友がいた。

数秘術でいうと
2番と4番の子は環境の変化にすごく敏感な数字！

責めないで、焦らないで。
その子にとって「安心できる場所」が
まず一番大事だよ。

数字を知ると
子どもの気持ちがわかるようになるよ！""",

    """数秘術を知って一番よかったこと。

子どもを変えようとしなくなったこと！

「なんでできないの」が
「そういう数字なんだ」に変わった瞬間から
子育てが楽になった。

子どもは変わらなくていい。
ママの見方が変わればいい。

数字を知るって、そういうことだよ！""",

    """「自分と子どもの数字を知りたい！」って
DMをたくさんもらうようになったから

数秘術の計算方法から
数字別の特徴まで全部まとめたnoteを作ったよ！

自分の数字、子どもの数字、
夫の数字まで全部わかる内容にした。

子育てに悩んでるママに
絶対読んでほしい内容だよ！
プロフのリンクからどうぞ！""",

    """子育てって、正解がなくてしんどいよね。

でもね、数秘術を知ってから
「正解を探さなくていい」ってわかった！

その子の数字に合わせるだけ。
それだけでいい。

あなたの子育て、間違ってないよ！
ただ、数字を知らなかっただけ！

一緒に楽しく子育てしよ！""",
]

# 今日の数秘のなな投稿インデックスを管理するファイル
NANA_INDEX_FILE = "nana_index.json"

def get_nana_index():
    try:
        with open(NANA_INDEX_FILE, "r") as f:
            data = json.load(f)
            return data.get("index", 0)
    except:
        return 0

def save_nana_index(index):
    with open(NANA_INDEX_FILE, "w") as f:
        json.dump({"index": index}, f)

# ── Claude APIで投稿文を生成 ──────────────────────────
async def generate_post_with_claude(prompt: str) -> str:
    headers = {
        "x-api-key": CLAUDE_API_KEY,
        "anthropic-version": "2023-06-01",
        "content-type": "application/json",
    }
    body = {
        "model": "claude-sonnet-4-20250514",
        "max_tokens": 1000,
        "messages": [{"role": "user", "content": prompt}],
    }
    async with httpx.AsyncClient(timeout=60) as client:
        r = await client.post("https://api.anthropic.com/v1/messages", headers=headers, json=body)
        r.raise_for_status()
        return r.json()["content"][0]["text"]

# ── スタエフRSSから最新エピソードを取得 ─────────────────
async def get_latest_standfm_episode():
    async with httpx.AsyncClient(timeout=30) as client:
        r = await client.get(STANDFM_RSS)
        feed = feedparser.parse(r.text)
        if feed.entries:
            entry = feed.entries[0]
            title = entry.get("title", "")
            summary = entry.get("summary", entry.get("description", ""))
            return title, summary
    return None, None

# ── yuupon09用の投稿を生成 ───────────────────────────
async def generate_yuupon09_post(title: str, summary: str) -> str:
    prompt = f"""あなたはKindle作家でママ支援をしているゆーぽんさんのSNS担当です。

以下のスタエフ音声配信の内容をもとに、X（Twitter）用の投稿文を作ってください。

【配信タイトル】
{title}

【配信内容の概要】
{summary}

【投稿の条件】
- ターゲット：子育て中のママ・パパ
- トーン：温かく、共感できる、前向き
- 140文字以内（Xの制限）
- スタエフで詳しく話してるよ！という流れで締める
- ハッシュタグを2〜3個つける（#子育て #ママ #時短育児 などから選ぶ）
- 絵文字を適度に使う

投稿文だけを出力してください。説明や前置きは不要です。"""
    return await generate_post_with_claude(prompt)

# ── 毎朝8:30に実行されるメインタスク ────────────────────
async def daily_post_task(client: discord.Client):
    today = datetime.now().strftime("%m/%d")
    print(f"[{today}] 毎日投稿タスク開始")

    # ① yuupon09チャンネル：スタエフ最新回から生成
    try:
        ch = client.get_channel(CH_YUUPON09)
        if ch:
            title, summary = await get_latest_standfm_episode()
            if title:
                post = await generate_yuupon09_post(title, summary)
                await ch.send(
                    f"📻 **今日のX投稿 (@yuupon09)** {today}\n\n"
                    f"━━━━━━━━━━━━━━━\n"
                    f"{post}\n"
                    f"━━━━━━━━━━━━━━━\n"
                    f"✅ 手直ししてコピペでアップしてね！"
                )
                print(f"[yuupon09] 投稿生成完了: {title}")
            else:
                await ch.send("⚠️ スタエフの最新エピソードが取得できませんでした。手動で投稿をお願いします。")
    except Exception as e:
        print(f"[yuupon09] エラー: {e}")

    # ② threads_suuhinonana：ストックから順番に配信
    try:
        ch = client.get_channel(CH_SUUHINONANA)
        if ch:
            index = get_nana_index()
            post = NANA_POSTS[index % len(NANA_POSTS)]
            next_index = (index + 1) % len(NANA_POSTS)
            save_nana_index(next_index)

            await ch.send(
                f"🔮 **今日のThreads投稿 (@suuhinonana)** {today}\n"
                f"（{index + 1}/{len(NANA_POSTS)}本目）\n\n"
                f"━━━━━━━━━━━━━━━\n"
                f"{post}\n"
                f"━━━━━━━━━━━━━━━\n"
                f"✅ 手直ししてコピペでアップしてね！"
            )
            print(f"[suuhinonana] 投稿 {index + 1}本目 配信完了")
    except Exception as e:
        print(f"[suuhinonana] エラー: {e}")

# ── Discord Botの起動 ────────────────────────────────
intents = discord.Intents.default()
intents.message_content = True
bot = discord.Client(intents=intents)
scheduler = AsyncIOScheduler(timezone="Asia/Tokyo")

@bot.event
async def on_ready():
    print(f"✅ {bot.user} としてログイン完了")
    # 毎朝8:30に実行
    scheduler.add_job(
        daily_post_task,
        CronTrigger(hour=8, minute=30, timezone="Asia/Tokyo"),
        args=[bot],
    )
    scheduler.start()
    print("⏰ スケジューラー起動 → 毎朝8:30に投稿生成")

@bot.event
async def on_message(message):
    if message.author == bot.user:
        return
    # 「今日の投稿作って」と言われたら手動実行
    if "今日の投稿作って" in message.content:
        await message.channel.send("少し待ってね⏳ 投稿を生成しています...")
        await daily_post_task(bot)

bot.run(DISCORD_TOKEN)
