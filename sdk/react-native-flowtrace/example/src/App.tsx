/**
 * FlowTrace 接入示例：createFlowTrace 门面 + 事件日志 + 手动 start/stop/flush/诊断。
 * tokenProvider 用本地 mock（真实接入换宿主登录态取 JWT）；endpoint 的 10.0.2.2 是
 * Android 模拟器访问宿主机 localhost（本地后端 bootRun 后即可联调上报）。
 */
import { useCallback, useEffect, useState } from 'react';
import {
  Button,
  FlatList,
  SafeAreaView,
  StyleSheet,
  Text,
  View,
} from 'react-native';
import {
  createFlowTrace,
  type Diagnostics,
  type FlowTrace,
  type FlowTraceEvent,
  type FlowTraceEventType,
} from 'react-native-flowtrace';

const ft: FlowTrace = createFlowTrace({
  endpoint: 'http://10.0.2.2:8080',
  deviceId: 'demo-device-0001',
  userId: 'user-demo-0001',
  tokenProvider: async () => `demo-token-${Date.now()}`,
});

const EXPOSED_EVENTS: FlowTraceEventType[] = [
  'status',
  'upload',
  'mode',
  'geofence',
  'queue-depth',
  'error',
];

export default function App() {
  const [log, setLog] = useState<string[]>([]);
  const [started, setStarted] = useState(false);
  const [diag, setDiag] = useState<Diagnostics | null>(null);

  useEffect(() => {
    const offs = EXPOSED_EVENTS.map((type) =>
      ft.on(type, (e: FlowTraceEvent) =>
        setLog((prev) =>
          [
            `${new Date().toLocaleTimeString()} ${JSON.stringify(e)}`,
            ...prev,
          ].slice(0, 50)
        )
      )
    );
    return () => offs.forEach((off) => off());
  }, []);

  const toggle = useCallback(async () => {
    if (started) {
      await ft.stop();
      setStarted(false);
    } else {
      await ft.start({ sessionId: `demo-${Date.now()}` });
      setStarted(true);
    }
  }, [started]);

  const flushNow = useCallback(async () => {
    await ft.flush('realtime');
  }, []);

  const refreshDiag = useCallback(async () => {
    setDiag(await ft.getDiagnostics());
  }, []);

  const purgeAll = useCallback(async () => {
    await ft.purgeAll();
  }, []);

  return (
    <SafeAreaView style={styles.container}>
      <Text style={styles.title}>FlowTrace 示例</Text>
      <View style={styles.actions}>
        <Button title={started ? '停止采集' : '开始采集'} onPress={toggle} />
        <Button title="立即上报" onPress={flushNow} />
        <Button title="诊断" onPress={refreshDiag} />
        <Button title="清空本地" onPress={purgeAll} />
      </View>
      <Text style={styles.section}>诊断</Text>
      <Text style={styles.mono}>
        {diag ? JSON.stringify(diag, null, 1) : '（点「诊断」刷新）'}
      </Text>
      <Text style={styles.section}>事件日志</Text>
      <FlatList
        style={styles.list}
        data={log}
        keyExtractor={(item, idx) => `${idx}-${item}`}
        renderItem={({ item }) => <Text style={styles.mono}>{item}</Text>}
        ListEmptyComponent={<Text style={styles.mono}>（暂无事件）</Text>}
      />
    </SafeAreaView>
  );
}

const styles = StyleSheet.create({
  container: {
    flex: 1,
    padding: 16,
    gap: 8,
  },
  title: {
    fontSize: 18,
    fontWeight: '600',
  },
  actions: {
    flexDirection: 'row',
    flexWrap: 'wrap',
    gap: 8,
  },
  section: {
    marginTop: 8,
    fontSize: 14,
    fontWeight: '600',
  },
  list: {
    flex: 1,
  },
  mono: {
    fontFamily: 'Menlo',
    fontSize: 11,
  },
});
