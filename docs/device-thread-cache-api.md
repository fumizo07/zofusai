# 端末取得済みスレッドキャッシュAPI（初期段階）

既存 cached_threads / cached_posts を再利用する。スキーマ変更なし。既存のWeb取得処理・キャッシュ補修処理は変更しない。両APIは既存Basic認証・同一HTTPS Origin・X-Personal-Search-Preview: 1 を必須とする。外部サイト通信なし。

- POST /api/device/v1/threads/web-cache-read : {"thread_url": "検証済み公開スレッドの初回URL"}。保存済み posts（post_no, posted_at, body, anchors）、実際のキャッシュキー thread_url、complete、fetched_at、last_accessed_at を返す。未保存なら空配列。読み取り時に更新・補修しない。
- POST /api/device/v1/threads/web-cache-save : {"thread_url": "...", "posts": [...] }。既存投稿は上書きせず新規投稿を追加。番号不明は日時・本文で重複を抑制。番号・本文・アンカーを検証。受信件数と保存済み件数を返す。部分結果は鮮度を更新しない。#1から#1000以上まで連続・不明番号なしの提出データだけ全件確認時刻を更新する。DB上のcompleteは保存済み番号集合による判定であり、投稿削除等の確認を保証しない。
- URLは既存Webのcanonicalルートに統一し、同じホスト・主ID・ttgidの初回表記候補の既存キーを優先する。複数キーの混合・移行は行わない。端末統合時は元の検索リンクを維持し、別ttgidの別表記を自動統合しない。
- 入出力2MiB、最大2000投稿。新規スレッドの既存キャッシュ上限到達時は409で拒否、削除なし。既存のWeb側のキャッシュ管理は従来通り。競合時の既存番号行は保護。失敗時の自動再試行なし。
- 初期段階はアプリ未接続。アプリ側で読み取り結果の統合・現行スレ差分取得・保存確認UIを追加する必要がある。本番DBでの検証は未実施。CIは隔離SQLite・架空データのみ。PostgreSQLの本番同等環境での確認は後工程。
