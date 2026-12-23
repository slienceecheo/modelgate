<script setup lang="ts">
import { onMounted, ref } from 'vue'
import { api } from '../api'

interface Route {
  modelAlias: string
  service: string
  priority: number
  enabled: boolean
}

const rows = ref<Route[]>([])
const error = ref('')

onMounted(async () => {
  try {
    rows.value = await api.get<Route[]>('/routes')
  } catch (e) {
    error.value = e instanceof Error ? e.message : String(e)
  }
})
</script>

<template>
  <div>
    <el-alert v-if="error" :title="error" type="error" :closable="false"/>
    <el-table :data="rows" border>
      <el-table-column prop="modelAlias" label="Model alias"/>
      <el-table-column prop="service" label="Service" width="180"/>
      <el-table-column prop="priority" label="Priority" width="100"/>
      <el-table-column label="Enabled" width="90">
        <template #default="{ row }">{{ row.enabled ? 'yes' : 'no' }}</template>
      </el-table-column>
    </el-table>
    <p class="hint">A route maps a public model alias to a service; highest priority wins on ties of alias.</p>
  </div>
</template>

<style scoped>
.hint { margin-top: 10px; font-size: 12px; color: #6b7280; }
</style>
