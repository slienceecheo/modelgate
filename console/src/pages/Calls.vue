<script setup lang="ts">
import { onMounted, ref } from 'vue'
import { api } from '../api'

interface Call {
  requestId: string
  apiKeyId: string | null
  model: string
  instanceName: string
  adapterType: string
  stream: boolean
  status: number
  promptTokens: number
  completionTokens: number
  cost: string
  currency: string | null
  ttftMs: number | null
  durationMs: number | null
  errorCode: string | null
  createdAt: string
}

interface CallsResponse {
  records: Call[]
  total: number
  totalCost: string
}

const rows = ref<Call[]>([])
const total = ref(0)
const page = ref(1)
const pageSize = ref(25)
const error = ref('')

async function load() {
  try {
    const offset = (page.value - 1) * pageSize.value
    const response = await api.get<CallsResponse>(`/calls?offset=${offset}&limit=${pageSize.value}`)
    rows.value = response.records
    total.value = response.total
    error.value = ''
  } catch (e) {
    error.value = e instanceof Error ? e.message : String(e)
  }
}

onMounted(load)
</script>

<template>
  <div>
    <el-alert v-if="error" :title="error" type="error" :closable="false"/>
    <el-table :data="rows" border size="small">
      <el-table-column prop="model" label="Model" width="150"/>
      <el-table-column prop="instanceName" label="Instance" width="130"/>
      <el-table-column prop="adapterType" label="Protocol" width="100"/>
      <el-table-column label="Stream" width="80">
        <template #default="{ row }">{{ row.stream ? 'yes' : 'no' }}</template>
      </el-table-column>
      <el-table-column label="Status" width="80">
        <template #default="{ row }">
          <span :style="{ color: row.status >= 400 ? '#dc2626' : '#16a34a' }">{{ row.status }}</span>
        </template>
      </el-table-column>
      <el-table-column prop="promptTokens" label="Prompt" width="80"/>
      <el-table-column prop="completionTokens" label="Completion" width="100"/>
      <el-table-column label="Cost" width="110">
        <template #default="{ row }">{{ row.cost }} {{ row.currency ?? '' }}</template>
      </el-table-column>
      <el-table-column prop="durationMs" label="Duration (ms)" width="120"/>
      <el-table-column prop="ttftMs" label="TTFT (ms)" width="100"/>
      <el-table-column prop="errorCode" label="Error" width="130"/>
      <el-table-column prop="createdAt" label="When" width="200"/>
    </el-table>
    <el-pagination
        style="margin-top: 10px"
        layout="total, prev, pager, next"
        :total="total"
        :page-size="pageSize"
        :current-page="page"
        @current-change="(p: number) => { page = p; load() }"/>
  </div>
</template>
