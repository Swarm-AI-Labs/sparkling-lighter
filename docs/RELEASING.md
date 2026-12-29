# Выпуск версии

Релиз собирает [`release.yml`](../.github/workflows/release.yml) по подписанному тегу `v*` на `main`. Он публикует zip, файл SHA-256 и attestation (подтверждение, что архив собран этим workflow из этого тега).

## Один раз: ключ подписи

Подойдёт отдельный SSH-ключ. Почта в `git config user.email` должна быть подтверждена в GitHub.

```sh
ssh-keygen -t ed25519 -f ~/.ssh/git_signing
gh auth refresh -s admin:ssh_signing_key
gh ssh-key add ~/.ssh/git_signing.pub --type signing --title "git signing"
git config gpg.format ssh
git config user.signingkey ~/.ssh/git_signing.pub
git config commit.gpgsign true
```

## Каждый релиз

1. В PR обновите номер версии. В `README.md` и `docs/sparkling-lighter.html` поставьте ссылку на архив релиза:
   `https://github.com/Swarm-AI-Labs/sparkling-lighter/releases/download/vX.Y.Z/sparkling-lighter-X.Y.Z.zip`
2. Получите одобрение второго владельца и выполните squash-merge.
3. Сразу после слияния поставьте подписанный тег. До публикации релиза новая ссылка на `main` отвечает 404.

   ```sh
   git switch main && git pull
   git tag -s vX.Y.Z -m "Sparkling Connect X.Y.Z"
   git tag -v vX.Y.Z   # для SSH нужен gpg.ssh.allowedSignersFile
   git push origin vX.Y.Z
   ```

4. Дождитесь workflow Release и проверьте архив [по инструкции из README](../README.md#проверка-архива).
5. Опубликуйте SHA-256 на сайте Sparkling. Второй канал нужен на случай, если изменён сам репозиторий.

Workflow остановится, если тег лёгкий, не подписан или стоит не на `main`, если страницы не ссылаются на архив этой версии или если не прошли тесты. Тег `v*` нельзя передвинуть или удалить. При сбое сети перезапустите workflow. При ошибке в коде выпустите следующую версию.
