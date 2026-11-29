"""运行示例 4：暖转接中的质检回放、授权撤回与再授权（真实 HTTP 双服务）。

用提交给本地电话模拟器的短文本片段代替音频，完整演示：
  ① 来电默认未授权：合格片段也进不了质检接口
  ② 来电人授权（拿到授权编号）后，新片段按模拟器接收顺序进入回放
  ③ 暖转接：等待与两位顾问私聊期间的片段按当时音路被判不合格；
     转接前后的合格片段接成同一份记录，说话者可区分来电人与接待顾问
  ④ 按编号撤回：整个授权范围（含已生成回放）立即退出质检
  ⑤ 通话中再次授权开启新一轮；撤回旧编号不影响新一轮
  ⑥ 挂机接待结束后仍可撤回、不能再授权；同号重送不重复、异内容被拒
  ⑦ 质检接口受配置的凭证保护；无媒体记录的历史接待明确显示无记录

用法：  .venv/bin/python -I scripts/demo_quality_recording.py
"""
from __future__ import annotations

import sys
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _services import Services  # noqa: E402

ALICE, BOB = "c-alice", "c-bob"
QA_AUTH = ("qa", "qa-password")  # 本地演示凭证，可用环境变量覆盖


def banner(title: str) -> None:
    print("\n" + "=" * 72)
    print(f"  {title}")
    print("=" * 72)


def send_fragment(client: httpx.Client, sim: str, rid: str,
                  seq: int, leg_id: str, text: str) -> dict:
    r = client.post(f"{sim}/media/fragments", json={
        "reception_id": rid, "seq": seq, "leg_id": leg_id, "text": text,
    })
    r.raise_for_status()
    frag = r.json()["fragment"]
    mark = "合格" if frag["eligible"] else f"不合格({frag['reason']})"
    print(f"    片段#{seq:<2} 腿={leg_id.split('-')[-1]:<9} "
          f"[{mark}] 文本={text!r}")
    return frag


def show_replay(client: httpx.Client, ctrl: str, rid: str) -> dict:
    body = client.get(
        f"{ctrl}/receptions/{rid}/qa/replay", auth=QA_AUTH).json()
    print(f"  质检回放 record_available={body['record_available']} "
          f"reason={body['reason']} counts={body['counts']}")
    for f in body["fragments"]:
        who = ("来电人" if f["speaker"]["role"] == "caller"
               else f"顾问 {f['speaker']['consultant_id']}")
        print(f"    #{f['seq']:<2} {who:<12} {f['text']!r}"
              f"  (授权 {f['consent_id'][:12]}…)")
    return body


def main() -> None:
    svc = Services()
    svc.start()
    ctrl, sim = svc.ctrl_url, svc.sim_url
    try:
        with httpx.Client(timeout=15.0) as client:
            banner("① 来电受理：Alice 接待来电 13800001111（默认未授权）")
            rec = client.post(f"{ctrl}/receptions", json={
                "caller_phone": "13800001111", "consultant_id": ALICE,
            }).json()
            rid = rec["reception_id"]
            caller = rec["caller"]["leg_id"]
            orig = caller.replace("caller", "original")
            print(f"  接待 {rid} stage={rec['stage']}")

            banner("② 未授权时的片段：音路合格也不进入质检回放")
            send_fragment(client, sim, rid, 1, orig, "您好，工号 Alice 为您服务")
            send_fragment(client, sim, rid, 2, caller, "我想查一下上个月的账单")
            import time
            time.sleep(0.6)  # 等模拟器把片段回报送达控制器
            body = show_replay(client, ctrl, rid)
            assert body["counts"]["received"] == 2
            assert body["counts"]["visible"] == 0
            assert body["reason"] == "not_authorized"
            print("  ✓ 未授权片段无法从质检接口取到")

            banner("③ 来电人授权录制，取得授权编号；之后的片段进入回放")
            grant = client.post(
                f"{ctrl}/receptions/{rid}/recording/consent").json()
            cid1 = grant["consent_id"]
            print(f"  授权编号 {cid1}（重复授权只返回同一编号）")
            again = client.post(
                f"{ctrl}/receptions/{rid}/recording/consent").json()
            assert again["consent_id"] == cid1 and again["replayed"] is True
            send_fragment(client, sim, rid, 3, orig, "请稍等，我帮您转接账单专员")
            send_fragment(client, sim, rid, 4, caller, "好的，谢谢")
            time.sleep(0.6)
            body = show_replay(client, ctrl, rid)
            assert [f["seq"] for f in body["fragments"]] == [3, 4]

            banner("④ 暖转接给 Bob：等待与私聊片段按当时音路被挡在外面")
            client.post(f"{ctrl}/receptions/{rid}/transfers",
                        json={"successor_consultant": BOB}).raise_for_status()
            client.post(
                f"{ctrl}/receptions/{rid}/transfers/accept").raise_for_status()
            stage = client.get(f"{ctrl}/receptions/{rid}").json()
            assert stage["stage"] == "CONSULT"
            succ = f"leg-{rid}-successor"
            print("  进入私下咨询：来电人不在任何顾问桥中")
            send_fragment(client, sim, rid, 5, orig, "这个客户要查账单，你接一下")
            send_fragment(client, sim, rid, 6, succ, "好的，什么情况？")
            send_fragment(client, sim, rid, 7, caller, "等待音乐中…（听不到私聊）")
            client.post(
                f"{ctrl}/receptions/{rid}/transfers/complete").raise_for_status()
            stage = client.get(f"{ctrl}/receptions/{rid}").json()
            assert stage["stage"] == "NONE" and \
                stage["original_consultant"] == BOB
            print("  正式交接完成：Bob 成为接待者，Alice 释放")
            send_fragment(client, sim, rid, 8, succ, "您好，我是账单专员 Bob")
            send_fragment(client, sim, rid, 9, caller, "账单好像多扣了一笔")
            time.sleep(0.6)
            body = show_replay(client, ctrl, rid)
            # 合格且授权：3,4（转接前 Alice）+ 8,9（转接后 Bob）；5,6,7 被挡
            assert [f["seq"] for f in body["fragments"]] == [3, 4, 8, 9]
            speakers = {f["seq"]: f["speaker"] for f in body["fragments"]}
            assert speakers[3]["consultant_id"] == ALICE
            assert speakers[8]["consultant_id"] == BOB
            assert speakers[9]["role"] == "caller"
            print("  ✓ 转接前后接成同一份记录；私聊/等待片段未进入；"
                  "说话者区分来电人与当时接待顾问")

            banner("⑤ 片段号幂等：同号重送不重复，异内容复用编号被拒绝")
            dup = client.post(f"{sim}/media/fragments", json={
                "reception_id": rid, "seq": 8, "leg_id": succ,
                "text": "您好，我是账单专员 Bob"}).json()
            assert dup["replayed"] is True
            conflict = client.post(f"{sim}/media/fragments", json={
                "reception_id": rid, "seq": 8, "leg_id": succ,
                "text": "偷换的内容"})
            assert conflict.status_code == 409
            print("  ✓ #8 重送返回首条（replayed=true）；异内容 409 拒绝")

            banner("⑥ 按编号撤回授权：整轮范围立即退出质检（含已生成回放）")
            client.post(f"{ctrl}/receptions/{rid}/recording/withdraw",
                        json={"consent_id": cid1}).raise_for_status()
            body = show_replay(client, ctrl, rid)
            assert body["record_available"] is False
            assert body["reason"] == "all_withdrawn"
            print("  ✓ 撤回后新请求立刻看不到旧内容")

            banner("⑦ 通话中再次授权：新一轮片段重新可见，旧片段不复活")
            grant2 = client.post(
                f"{ctrl}/receptions/{rid}/recording/consent").json()
            cid2 = grant2["consent_id"]
            assert cid2 != cid1
            send_fragment(client, sim, rid, 10, succ, "帮您核对到了，是年费扣款")
            time.sleep(0.6)
            body = show_replay(client, ctrl, rid)
            assert [f["seq"] for f in body["fragments"]] == [10]
            # 再撤回一次旧编号不影响新一轮
            client.post(f"{ctrl}/receptions/{rid}/recording/withdraw",
                        json={"consent_id": cid1}).raise_for_status()
            body = show_replay(client, ctrl, rid)
            assert [f["seq"] for f in body["fragments"]] == [10]
            print("  ✓ 新旧轮互不影响；重送旧授权/撤回旧编号都不能恢复旧片段")

            banner("⑧ 挂机结束接待：仍可撤回、不能再授权；凭证保护生效")
            client.post(f"{ctrl}/receptions/{rid}/hangup").raise_for_status()
            no_grant = client.post(
                f"{ctrl}/receptions/{rid}/recording/consent")
            assert no_grant.status_code == 409
            client.post(f"{ctrl}/receptions/{rid}/recording/withdraw",
                        json={"consent_id": cid2}).raise_for_status()
            body = show_replay(client, ctrl, rid)
            assert body["fragments"] == []
            no_auth = client.get(
                f"{ctrl}/receptions/{rid}/qa/replay")
            bad_auth = client.get(
                f"{ctrl}/receptions/{rid}/qa/replay",
                auth=("qa", "wrong-password"))
            assert no_auth.status_code == 401 and bad_auth.status_code == 401
            print("  ✓ 结束后授权被拒(409)、撤回仍成功；无凭证/错凭证均 401")

            banner("⑨ 无媒体记录的历史接待：明确显示无可用记录")
            legacy = client.post(f"{ctrl}/receptions", json={
                "caller_phone": "13900007777", "consultant_id": ALICE,
            }).json()
            client.post(
                f"{ctrl}/receptions/{legacy['reception_id']}/hangup"
            ).raise_for_status()
            legacy_qa = client.get(
                f"{ctrl}/receptions/{legacy['reception_id']}/qa/replay",
                auth=QA_AUTH).json()
            assert legacy_qa["record_available"] is False
            assert legacy_qa["reason"] == "no_media_record"
            print(f"  ✓ 历史接待 {legacy['reception_id']}："
                  f"{legacy_qa['message']}")
            print("\n全部断言通过：暖转接质检回放、授权撤回与再授权行为正确。")
    finally:
        svc.stop()


if __name__ == "__main__":
    main()
