import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:flutter/material.dart' hide Router;
import 'package:shelf/shelf.dart';
import 'package:shelf/shelf_io.dart';
import 'package:shelf_router/shelf_router.dart';

void main() {
  runApp(const ZeppLocalServerApp());
}

class ZeppLocalServerApp extends StatefulWidget {
  const ZeppLocalServerApp({super.key});

  @override
  State<ZeppLocalServerApp> createState() => _ZeppLocalServerAppState();
}

class _ZeppLocalServerAppState extends State<ZeppLocalServerApp> {
  HttpServer? _server;

  final _events = <String>[];
  final _controller = StreamController<String>.broadcast();
  late final StreamSubscription<String> _sub;

  @override
  void initState() {
    super.initState();
    _sub = _controller.stream.listen((msg) {
      if (!mounted) return;
      setState(() => _events.insert(0, msg));
    });
    _startServer();
  }

  Future<void> _startServer() async {
    final router = Router();

    // (*) PATCH /steps 핸들러: 데이터 처리 로직만 변경
    router.add('PATCH', '/steps', (Request req) async {
      final body = await req.readAsString();
      try {
        // 1. JSON 파싱
        final parsed = jsonDecode(body);
        if (parsed is! List) {
          throw FormatException('Array expected');
        }

        int sensorCount = 0;
        int sleepCount = 0;

        // 2. 리스트 순회하며 데이터 분류 및 로깅
        for (final item in parsed) {
          final ts = (item['ts'] as num?)?.toInt() ?? 0;
          final dt = (ts != 0)
              ? DateTime.fromMillisecondsSinceEpoch(ts).toIso8601String()
              : 'N/A';

          // --- A. 센서 데이터 ---
          if (item.containsKey('step_count')) {
            sensorCount++;
            final step = item['step_count'];
            final hr = item['heart_rate'];
            final light = item['light'];
            // [추가] 휴식기 심박수
            final restingHr = item['resting_hr'];

            _controller.add(
                '[센서] $dt\n'
                '걸음:$step\n'
                '심박수:$hr\n'
                '휴식기 심박수:$restingHr\n'
                '조도:$light\n');
          }
          // --- B. 수면 데이터 ---
          else if (item.containsKey('score')) {
            sleepCount++;
            final score = item['score'];

            // [추가] 요청하신 모든 필드 수신
            final startTime = item['startTime'];
            final endTime = item['endTime'];
            final total = item['totalTime'];      // In Bed Time
            final actual = item['sleepLength'];   // Actual Sleep Time

            // [추가] 배열 데이터는 내용을 볼 수 있게 문자열로 변환(jsonEncode)
            final naps = jsonEncode(item['naps']);
            final stages = jsonEncode(item['stages']);

            _controller.add(
                '[수면] $dt\n'
                '점수:$score, 시작:$startTime, 종료:$endTime\n'
                '실제 수면:$actual, 인 베드:$total\n'
                '-----------------------------------\n'
                '낮잠:\n'
                '$naps\n'
                '-----------------------------------\n'
                '수면 단계:\n'
                '$stages'
            );
          }
          // --- C. 기타 ---
          else {
            _controller.add('[기타] $dt\n  알 수 없는 데이터 형식');
          }
        }

        // 최종 요약 로그
        _controller.add('=== 전송 완료 (센서:$sensorCount개, 수면:$sleepCount개) ===');

        return Response.ok(jsonEncode({'message': '수신 성공'}), headers: {
          'content-type': 'application/json',
        });

      } catch (e) {
        return Response(
          400,
          body: jsonEncode({'error': 'JSON 파싱 오류: $e'}),
          headers: {'content-type': 'application/json'},
        );
      }
    });

    // 미들웨어 및 서버 실행
    final handler = const Pipeline()
        .addMiddleware(logRequests())
        .addHandler(router);

    // 0.0.0.0 바인딩
    final server = await serve(handler, InternetAddress.anyIPv4, 3000);

    setState(() => _server = server);
    _controller.add('서버 시작: http://${server.address.address}:${server.port}');
  }

  @override
  void dispose() {
    _sub.cancel();
    _controller.close();
    _server?.close(force: true);
    super.dispose();
  }

  // (*) UI 부분: 처음에 주셨던 코드의 디자인을 100% 그대로 유지했습니다.
  @override
  Widget build(BuildContext context) {
    final addr = _server != null
        ? '서버 실행 중: http://${_server!.address.address}:${_server!.port}'
        : '서버 시작 중...';

    return MaterialApp(
      home: Scaffold(
        appBar: AppBar(title: const Text('Zepp Local Server')),
        body: Column(
          crossAxisAlignment: CrossAxisAlignment.stretch,
          children: [
            Container(
              color: Colors.black12,
              padding: const EdgeInsets.all(12),
              child: Text(addr),
            ),
            const Padding(
              padding: EdgeInsets.all(12),
              child: Text('수신 로그'),
            ),
            const Divider(height: 1),
            Expanded(
              child: ListView.separated(
                itemBuilder: (_, i) => ListTile(
                  title: Text(_events[i], style: const TextStyle(fontSize: 14)),
                  contentPadding: const EdgeInsets.symmetric(horizontal: 16, vertical: 4),
                ),
                separatorBuilder: (_, __) => const Divider(height: 1),
                itemCount: _events.length,
              ),
            ),
          ],
        ),
      ),
    );
  }
}