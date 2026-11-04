# Worker do portátil

O portátil usa o executor Docker. Precisa de chegar ao Orchestrator pela VPN e de montar por NFS os mesmos ficheiros que o servidor usa para os jobs. A configuração local fica em `.local-worker.env`, fora do Git.

## Preparar uma instalação nova

A partir da raiz do repositório, cria o ficheiro **apenas se ainda não existir**:

```sh
test -e .local-worker.env || cp .local-worker.env.example .local-worker.env
```

Revê o [exemplo](../.local-worker.env.example) antes de arrancar. Para o portátil do Tiago, o perfil usado no teste foi `VPN_CONNECTION="softcps - TCP"`. Usa o nome exato do perfil NetworkManager autorizado para o NFS. Confirma `WORKER_ID`, `OPEVA_SERVER`, `NFS_SERVER`, `NFS_EXPORT` e `MOUNT_POINT`. Em `WORKER_AGENT_IMAGE` usa uma revisão publicada do agente; `WORKER_JOB_IMAGE` é a imagem de execução por omissão. Não substituas um ficheiro privado já configurado pelos valores do exemplo.

Para jobs que exigem GPU, ativa `WORKER_ENABLE_GPU=true` e `WORKER_REQUIRE_GPU=true`. Confirma que o Docker consegue usar a GPU antes de aceitar trabalho.

## Arrancar, verificar e parar

Executa os comandos na raiz do repositório. O [helper](../scripts/local_worker.sh) usa o perfil configurado, monta o export e inicia o worker. Com o watchdog ativo tenta recuperar a ligação; isso não garante que um job sobreviva a uma queda da VPN.

```sh
sudo scripts/local_worker.sh serve
sudo scripts/local_worker.sh status
sudo scripts/local_worker.sh logs
```

Para testar o NFS separadamente, usa `sudo scripts/local_worker.sh mount` e confirma a montagem com `findmnt --mountpoint /mnt/opeva_shared` (ajusta se alteraste `MOUNT_POINT`). Se o servidor recusar o acesso, verifica o perfil VPN, o endereço de origem e a autorização do export. Um worker visível na lista de hosts pode continuar sem acesso aos ficheiros.

Para parar, usa `sudo scripts/local_worker.sh stop` e verifica o estado antes de desligar a VPN. A paragem normal pede ao worker que deixe de aceitar jobs e aguarda o trabalho ativo até ao limite configurado. Reserva `stop --force` para interromper deliberadamente a execução.
