<script setup lang="ts">
import { onMounted, ref } from 'vue'
import { ElMessage, ElMessageBox } from 'element-plus'
import { api } from '../api'

interface ApiKeyRow {
  id: number
  keyHash: string
  name: string
  enabled: boolean
}

const rows = ref<ApiKeyRow[]>([])
const error = ref('')
const form = ref({ name: '', key: '' })
const creating = ref(false)

async function load() {
  try {
    rows.value = await api.get<ApiKeyRow[]>('/apikeys')
    error.value = ''
  } catch (e) {
    error.value = e instanceof Error ? e.message : String(e)
  }
}

async function create() {
  if (!form.value.name || !form.value.key) {
    ElMessage.warning('name and key are both required')
    return
  }
  creating.value = true
  try {
    await api.post('/apikeys', { name: form.value.name, key: form.value.key })
    form.value = { name: '', key: '' }
    await load()
  } catch (e) {
    ElMessage.error(e instanceof Error ? e.message : String(e))
  } finally {
    creating.value = false
  }
}

async function remove(row: ApiKeyRow) {
  await ElMessageBox.confirm(`Delete API key "${row.name}"?`, 'Confirm', { type: 'warning' })
  try {
    await api.del(`/apikeys/${row.id}`)
    await load()
  } catch (e) {
    ElMessage.error(e instanceof Error ? e.message : String(e))
  }
}

onMounted(load)
</script>

<template>
  <div>
    <el-alert v-if="error" :title="error" type="error" :closable="false"/>
    <el-card shadow="never" header="Register a key" style="margin-bottom: 12px">
      <el-form inline>
        <el-form-item label="Name">
          <el-input v-model="form.name" placeholder="e.g. ci" style="width: 180px"/>
        </el-form-item>
        <el-form-item label="Key">
          <el-input v-model="form.key" type="password" show-password placeholder="sk-..." style="width: 260px"/>
        </el-form-item>
        <el-form-item>
          <el-button type="primary" :loading="creating" @click="create">Add</el-button>
        </el-form-item>
      </el-form>
      <p class="hint">The key is hashed on arrival (SHA-256, first 16 hex) and never stored; the table shows the hash.</p>
    </el-card>

    <el-table :data="rows" border>
      <el-table-column prop="id" label="ID" width="70"/>
      <el-table-column prop="name" label="Name" width="200"/>
      <el-table-column prop="keyHash" label="Key identity"/>
      <el-table-column label="Enabled" width="90">
        <template #default="{ row }">{{ row.enabled ? 'yes' : 'no' }}</template>
      </el-table-column>
      <el-table-column label="" width="90">
        <template #default="{ row }">
          <el-button size="small" type="danger" link @click="remove(row)">Delete</el-button>
        </template>
      </el-table-column>
    </el-table>
  </div>
</template>

<style scoped>
.hint { margin: 6px 0 0; font-size: 12px; color: #6b7280; }
</style>
