import SwiftUI
import AppKit

let blue = Color(red:0.31,green:0.65,blue:1)
let sky = Color(red:0.65,green:0.84,blue:1)
let helpText = "Помогите подключить наш счёт Lighter к Sparkling. Проверьте сеть и разрешение на комиссию Sparkling. Подготовьте файл подключения на моём Mac и помогите сверить данные с ботом до начала торговли. Ключи в чат не отправляйте."

func verify(_ path:String?, _ network:String) -> String {
    guard let url=Bundle.main.url(forAuxiliaryExecutable:"CheckConnection") else {return "missing"}
    let proc=Process(), input=Pipe(), output=Pipe()
    proc.executableURL=url
    proc.standardInput=input
    proc.standardOutput=output
    proc.standardError=FileHandle.nullDevice
    proc.environment=["SPARKLING_NETWORK":network,"HOME":NSHomeDirectory(),"PATH":"/usr/bin:/bin","LANG":"en_US.UTF-8","TMPDIR":NSTemporaryDirectory()]
    for key in ["SPARKLING_CONFIG", "SPARKLING_STATE_DIR"] {
        if let value = ProcessInfo.processInfo.environment[key] {
            proc.environment?[key] = value
        }
    }
    do {
        let payload = try JSONSerialization.data(withJSONObject: path.map{["path":$0]} ?? ["mode":"public"])
        try proc.run()
        try input.fileHandleForWriting.write(contentsOf:payload)
        try input.fileHandleForWriting.close()
        proc.waitUntilExit()
        let data=output.fileHandleForReading.readDataToEndOfFile()
        if proc.terminationStatus != 0 {return "unverified"}
        return String(decoding:data,as:UTF8.self).trimmingCharacters(in:.whitespacesAndNewlines)
    } catch {return "missing"}
}

struct Wizard: View {
    @State var network = "testnet"
    @State var status = "home"
    @State var copied = false
    var preset:String { NSHomeDirectory()+"/.config/sparkling-lighter-fund/\(network).env" }
    var hasPreset:Bool { FileManager.default.fileExists(atPath:preset) }
    var checking:Bool { status == "checking" }
    func check(_ path:String?){
        status="checking"
        DispatchQueue.global(qos:.userInitiated).async {
            let response=verify(path, network)
            DispatchQueue.main.async{status=response}
        }
    }
    func choose(){
        let panel=NSOpenPanel()
        panel.title="Выберите файл подключения Lighter"
        panel.prompt="Проверить счёт"
        panel.message="Выберите файл настроек Sparkling, который подготовил владелец счёта. Не выбирайте файлы кошелька."
        panel.canChooseDirectories=false
        panel.canChooseFiles=true
        panel.allowsMultipleSelection=false
        panel.showsHiddenFiles=true
        panel.resolvesAliases=false
        if panel.runModal() == .OK, let file=panel.url {check(file.path)}
    }
    func action(_ label:String,_ icon:String,_ primary:Bool=false,_ run:@escaping ()->Void)-> some View{
        Button(action:run){
            HStack(spacing:13){
                Image(systemName:icon).font(.system(size:18)).frame(width:24)
                Text(label).font(.system(size:16,weight:.semibold))
                Spacer()
                Image(systemName:"chevron.right").font(.system(size:13,weight:.bold))
            }.padding(.horizontal,18).frame(height:54)
              .foregroundColor(primary ? .black:.white)
              .background(primary ? blue:Color.white.opacity(0.085))
              .cornerRadius(15).overlay(RoundedRectangle(cornerRadius:15).stroke(Color.white.opacity(primary ? 0 : 0.075),lineWidth:1)).contentShape(Rectangle())
        }.buttonStyle(.plain)
    }
    var result:(String,String,Bool){
        if status.hasPrefix("verified "), let id=Int(status.dropFirst(9)), id>=0 {
            return ("Счёт №\(String(id)) проверен","Условия счёта и доступ к данным счёта подтверждены. Проверка завершена. До начала торговли сверьте позиции и заявки с Lighter вместе с тем, кто обслуживает бота.",true)
        }
        switch status {
        case "public":return ("Биржа отвечает","Получены обновления цен. Эта проверка не использовала ваш счёт. Для проверки счёта выберите файл подключения.",true)
        case "invalid":return ("Файл не подошёл","Выберите файл подключения Sparkling для Lighter. Если его нет, попросите владельца счёта подготовить файл на этом Mac.",false)
        case "permissions":return ("Проверьте доступ к файлу","Попросите специалиста сделать файл доступным только вам. Не передавайте содержимое файла в чат.",false)
        case "busy":return ("Счёт уже используется","Попросите владельца приостановить бота и повторите проверку, когда он подтвердит остановку.",false)
        case "pending":return ("Есть неподтверждённые заявки","Перед запуском бота попросите владельца сверить статус заявок и сделки в Lighter. Повторно отправлять заявки нельзя.",false)
        case "terms":return ("Проверьте условия подключения","Поместите полученный от Sparkling файл выбранной сети рядом с приложением. Проверьте его содержимое и права доступа.",false)
        case "missing":return ("Мастер не запустился","Проверьте комплект вместе со специалистом. Не отключайте защиту компьютера.",false)
        case "timeout":return ("Биржа не ответила вовремя","Проверьте интернет и попробуйте позже. Проверка счёта не завершена.",false)
        default:return ("Связь не подтверждена","Проверьте соединение с интернетом. Если ошибка повторится, попросите владельца проверить сеть, файл подключения и разрешение для Sparkling.",false)
        }
    }
    var body: some View{
        VStack(alignment:.leading,spacing:14){
            HStack(spacing:7){
                if let url = Bundle.main.url(forResource:"SparklingMark",withExtension:"png"), let mark = NSImage(contentsOf:url) {
                    Image(nsImage:mark).resizable().frame(width:34,height:34)
                } else {
                    Image(systemName:"sparkle").foregroundColor(blue).font(.system(size:25))
                }
                Text("sparkling").font(.system(size:24,weight:.semibold)).tracking(-1.1)
                Spacer()
                Text("Lighter Core").foregroundColor(blue).font(.system(size:18,weight:.semibold)).tracking(-0.55)
            }.padding(.bottom,8)
            if status=="home" {
                Picker("Сеть", selection:$network) {
                    Text("Testnet · тестовые средства").tag("testnet")
                    Text("Mainnet · реальные средства").tag("mainnet")
                }.pickerStyle(.segmented)
                if hasPreset {action("Проверить сохранённый счёт","checkmark.shield",true){check(preset)}}
                action(hasPreset ? "Выбрать другой файл":"Выбрать файл подключения","folder",!hasPreset){choose()}
                action("У меня нет файла","questionmark.circle"){copied=false;status="help"}
                action("Проверить связь без счёта","waveform.path.ecg"){check(nil)}
            } else if checking {
                Spacer()
                HStack(spacing:18){ProgressView().controlSize(.regular);Text("Проверяем связь с Lighter…").font(.system(size:21,weight:.semibold))}
                Spacer()
            } else if status=="help" {
                Text(helpText).font(.system(size:16)).lineSpacing(4).textSelection(.enabled).fixedSize(horizontal:false,vertical:true).padding(14).background(Color.white.opacity(0.06)).cornerRadius(14)
                Spacer()
                action(copied ? "Текст скопирован":"Скопировать текст","doc.on.doc",true){
                    NSPasteboard.general.clearContents()
                    copied=NSPasteboard.general.setString(helpText,forType:.string)
                }
                action("Назад","arrow.left"){status="home"}
            } else {
                Spacer()
                Image(systemName:result.2 ? "checkmark.circle.fill":"exclamationmark.triangle.fill").foregroundColor(result.2 ? blue:.orange).font(.system(size:36))
                Text(result.0).font(.system(size:27,weight:.semibold))
                Text(result.1).font(.system(size:16)).lineSpacing(4).fixedSize(horizontal:false,vertical:true)
                Spacer()
                action("Вернуться к началу","arrow.left",true){status="home"}
            }
        }.padding(28).frame(width:510,height:status == "home" ? (hasPreset ? 432 : 364) : (status == "help" ? 421 : 372),alignment:.center).foregroundColor(.white)
        .background(LinearGradient(colors:[Color(red:0.045,green:0.115,blue:0.22), Color(red:0.025,green:0.035,blue:0.052)],startPoint:.topLeading,endPoint:.bottomTrailing))
        .preferredColorScheme(.dark)
    }
}
@main
struct ConnectApp: App {
    var body: some Scene{
        Window("Sparkling · Lighter Core", id:"main"){
            Wizard()
        }.windowResizability(.contentSize)
    }
}
