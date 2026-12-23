<script setup lang="ts">
import { onMounted, ref } from 'vue'
import { api } from '../api'

interface Rule {
  scope: string
  target: string
  algorithm: string
  limit: number
  windowMs: number
  warmupMs: number
}

const rows = ref<Rule[]>([])
const error = ref('')

onMounted(async () => {
  try {
    rows.value = await api.get<Rule[]>('/ratelimits')
  } catch (e) {
    error.value = e instanceof Error ? e.message : String(e)
  }
})
</script>

<template>
  <div>
    <el-alert v-if="error" :title="error" type="error" :closable="false"/>
    <el-table :data="rows" border>
      <el-table-column prop="scope" label="Scope" width="110"/>
      <el-table-column prop="target" label="Target" width="150"/>
      <el-table-column prop="algorithm" label="Algorithm" width="200"/>
      <el-table-column prop="limit" label="Limit" width="90"/>
      <el-table-column prop="windowMs" label="Window (ms)" width="110"/>
      <el-table-column prop="warmupMs" label="Warm-up (ms)" width="110"/>
    </el-table>
    <p class="hint">
      Rules are evaluated api_key first, then instance. A refusal costs the caller the quota it already charged —
      charges are not rolled back. warmupMs is carried in the schema but no algorithm reads it yet.
    </p>
  </div>
</template>

<style scoped>
.hint { margin-top: 10px; font-size: 12px; color: #6b7280; }
</style>
