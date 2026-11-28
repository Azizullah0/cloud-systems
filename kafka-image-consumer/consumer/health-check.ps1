Write-Host "================================================" -ForegroundColor Cyan
Write-Host "     LEAF IMAGE MANAGEMENT SYSTEM - HEALTH CHECK" -ForegroundColor Cyan
Write-Host "================================================" -ForegroundColor Cyan

Write-Host "`n1. POD STATUS:" -ForegroundColor Green
kubectl get pods -n leaf-image-management-system

Write-Host "`n2. CAMERA JOB (Data Producer):" -ForegroundColor Green
kubectl logs -n leaf-image-management-system deployment/camera --tail=3

Write-Host "`n3. KAFKA TOPICS:" -ForegroundColor Green
kubectl exec -n leaf-image-management-system deployment/kafka-broker -- /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092

Write-Host "`n4. YOUR CONSUMER STATUS:" -ForegroundColor Green
kubectl logs -n leaf-image-management-system -l app=assignment2-consumer --tail=5

Write-Host "`n5. DATABASE COUNTS:" -ForegroundColor Green
$mongoPod = "mongodb-consumer-69ccb5dc4d-smp9r"
if ($mongoPod) {
    kubectl exec $mongoPod -n leaf-image-management-system -- mongosh imagedbplantconsumer --quiet --eval "
    print('Consumer DB:');
    print('  Pepper: ' + db.imagecolplantpepper.countDocuments());
    print('  Potato: ' + db.imagecolplantpotato.countDocuments());
    print('  Tomato: ' + db.imagecolplanttomato.countDocuments());
    "
} else {
    Write-Host "   MongoDB Consumer pod not found!" -ForegroundColor Red
}

Write-Host "`n6. TEST CONSUMER API ENDPOINTS:" -ForegroundColor Green
$portForwardJob = Start-Job -ScriptBlock {
    kubectl port-forward svc/assignment2-consumer 8080:8080 -n leaf-image-management-system 2>&1 | Out-Null
}
Start-Sleep -Seconds 3

try {
    $health = Invoke-RestMethod -Uri "http://localhost:8080/health" -TimeoutSec 5
    Write-Host "   Health endpoint: $($health.status)" -ForegroundColor Gray
} catch {
    Write-Host "   Health endpoint failed" -ForegroundColor Yellow
}

try {
    $total = Invoke-RestMethod -Uri "http://localhost:8080/image-plant/pepper/total" -TimeoutSec 5
    Write-Host "   Pepper total images: $($total.total_images)" -ForegroundColor Gray
} catch {
    Write-Host "   Total endpoint failed" -ForegroundColor Yellow
}

Stop-Job $portForwardJob -ErrorAction SilentlyContinue
Remove-Job $portForwardJob -Force -ErrorAction SilentlyContinue

Write-Host "`n================================================" -ForegroundColor Cyan
Write-Host "              CHECK COMPLETE" -ForegroundColor Green
Write-Host "================================================" -ForegroundColor Cyan