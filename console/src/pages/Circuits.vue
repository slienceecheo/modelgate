<script setup lang="ts">
import { onMounted, ref } from 'vue'
import { api } from '../api'

interface Circuit {
  instance: string
  state: string
  failureRate: number
  windowRequests: number
  windowFailures: number
  openedAtMillis: number
  health: string
}

const rows = ref<Circuit[]>([])
const error = ref('')

onMounted(async () => {
  try {
    rows.value = await api.get<Circuit[]>('/circuits')
  } catch (e) {
    error.value = e instanceof Error ? e.message : String(e)
  }
})
</script>

<template>
  <div>
    <el-alert v-if="error" :title="error" type="error" :closable="false"/>
    <el-table :data="rows" border>
      <el-table-column prop="instance" label="Instance" width="160"/>
      <el-table-column label="Circuit" width="120">
        <template #default="{ row }">
          <el-tag :type="row.state === 'OPEN' ? 'danger' : (row.state === 'HALF_OPEN' ? 'warning' : 'success')">
            {{ row.state }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column label="Failure rate" width="140">
        <template #default="{ row }">{{ (row.failureRate * 100).toFixed(1) }}%</template>
      </el-table-column>
      <el-table-column prop="windowRequests" label="Requests in window" width="160"/>
      <el-table-column prop="windowFailures" label="Failures in window" width="150"/>
      <el-table-column label="Health" width="110">
        <template #default="{ row }">
          <el-tag :type="row.health === 'DOWN' ? 'danger' : (row.health === 'UP' ? 'success' : 'info')">
            {{ row.health }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column prop="openedAtMillis" label="Opened at (ms)" width="160"/>
    </el-table>
    <p class="hint">
      The breaker trips on the failure <b>rate</b> over a sliding window, and only once the window holds at least
      the configured minimum number of requests. In half-open it admits one probe.
    </p>
  </div>
</template>

<style scoped>
.hint { margin-top: 10px; font-size: 12px; color: #6b7280; }
</style>
