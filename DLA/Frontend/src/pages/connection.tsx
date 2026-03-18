import { useEffect, useState } from "react"
import { useNavigate } from "react-router-dom"
import { FaEye, FaEyeSlash } from "react-icons/fa"
const Connection = () => {

  const navigate = useNavigate()

  const [sourceConfig,setSourceConfig] = useState<any>({})
  const [cloudConfig,setCloudConfig] = useState<any>({})
  const [targetConfig,setTargetConfig] = useState<any>({})

  const [selectedSource,setSelectedSource] = useState("")
  const [selectedCloud,setSelectedCloud] = useState("")
  const [selectedTarget,setSelectedTarget] = useState("")

  const [sourceData,setSourceData] = useState<any>({})
  const [cloudData,setCloudData] = useState<any>({})
  const [targetData,setTargetData] = useState<any>({})

  const [showField,setShowField] = useState<{[key:string]:boolean}>({})

  const [showMapperButton,setShowMapperButton] = useState(false)
  const [toast,setToast] = useState("")


  useEffect(()=>{

    fetch("/configuration/source.json")
    .then(res=>res.json())
    .then(data=>{
      setSourceConfig(data)
      setSelectedSource(Object.keys(data)[0])
    })

    fetch("/configuration/cloud.json")
    .then(res=>res.json())
    .then(data=>{
      setCloudConfig(data)
      setSelectedCloud(Object.keys(data)[0])
    })

    fetch("/configuration/target.json")
    .then(res=>res.json())
    .then(data=>{
      setTargetConfig(data)
      setSelectedTarget(Object.keys(data)[0])
    })

  },[])


  const handleChange = (type:string,field:string,value:string)=>{

    if(type==="source"){
      setSourceData({...sourceData,[field]:value})
    }

    if(type==="cloud"){
      setCloudData({...cloudData,[field]:value})
    }

    if(type==="target"){
      setTargetData({...targetData,[field]:value})
    }

  }


  const isSensitiveField = (field:string) => {

    const sensitiveKeywords = ["password","secret","token","key"]

    return sensitiveKeywords.some(k =>
      field.toLowerCase().includes(k)
    )

  }


  const handleSaveConfiguration = async () => {

    const sourceDataFormatted = {
      [selectedSource.toLowerCase()]: sourceData
    }

    const payload = {
      source: selectedSource.toLowerCase(),
      cloud: selectedCloud.toLowerCase(),
      target: selectedTarget.toLowerCase(),
      data: {
        ...sourceDataFormatted,
        [selectedCloud.toLowerCase()]: cloudData,
        [selectedTarget.toLowerCase()]: targetData
      }
    }

    try {
      const response = await fetch("http://localhost:8000/save-credentials", {
        method: "POST",
        headers: {
          "Content-Type": "application/json"
        },
        body: JSON.stringify(payload)
      })

      const res = await response.json()

      if (response.ok) {
        setToast("Configuration saved successfully!")
        setShowMapperButton(true)
        
        // Save these in localStorage or state to pass to SourceMapper
        localStorage.setItem("selectedSource", selectedSource.toLowerCase())
        localStorage.setItem("selectedCloud", selectedCloud.toLowerCase())
        localStorage.setItem("selectedTarget", selectedTarget.toLowerCase())

        setTimeout(() => {
          setToast("")
        }, 3000)
      } else {
        setToast(`Error: ${res.detail || "Failed to save configuration"}`)
        setTimeout(() => {
          setToast("")
        }, 3000)
      }
    } catch (error) {
      setToast("Network error. Is the backend running?")
      setTimeout(() => {
        setToast("")
      }, 3000)
    }

  }


  return (

    <div className="min-h-screen bg-gradient-to-br from-blue-50 to-indigo-100 p-10">

      {/* TOAST MESSAGE */}

      {toast && (

        <div className="fixed top-5 right-5 bg-green-600 text-white px-6 py-3 rounded-lg shadow-lg animate-slideIn">
          {toast}
        </div>

      )}

      {/* TITLE */}

      <h1 className="text-4xl font-bold text-center mb-12 text-gray-800">
        Data Migration Configuration
      </h1>


      {/* CARDS */}

      <div className="grid grid-cols-3 gap-8 max-w-6xl mx-auto">

        {/* SOURCE */}

        <div className="bg-white p-6 rounded-2xl shadow-lg">

          <h2 className="text-xl font-semibold mb-4 text-blue-600">
            Source
          </h2>

          <select
          className="input"
          value={selectedSource}
          onChange={(e)=>setSelectedSource(e.target.value)}
          >

          {Object.keys(sourceConfig).map((key)=>(
            <option key={key}>{key}</option>
          ))}

          </select>

          {selectedSource && Object.keys(sourceConfig[selectedSource] || {}).map((field)=>(
           <div key={field} className="relative">

<input
className="input pr-10"
placeholder={field}
type={isSensitiveField(field) && !showField[`source-${field}`] ? "password" : "text"}
onChange={(e)=>handleChange("source",field,e.target.value)}
/>

{isSensitiveField(field) && (
<span
onClick={()=>setShowField({
...showField,
[`source-${field}`]: !showField[`source-${field}`]
})}
className="absolute right-3 top-3 cursor-pointer"
>
{showField[`source-${field}`] ? <FaEyeSlash /> : <FaEye />}
</span>
)}

</div>
          ))}

        </div>


        {/* CLOUD */}

        <div className="bg-white p-6 rounded-2xl shadow-lg">

          <h2 className="text-xl font-semibold mb-4 text-green-600">
            Cloud
          </h2>

          <select
          className="input"
          value={selectedCloud}
          onChange={(e)=>setSelectedCloud(e.target.value)}
          >

          {Object.keys(cloudConfig).map((key)=>(
            <option key={key}>{key}</option>
          ))}

          </select>

          {selectedCloud && Object.keys(cloudConfig[selectedCloud] || {}).map((field)=>(
            <div key={field} className="relative">

<input
className="input pr-10"
placeholder={field}
type={isSensitiveField(field) && !showField[`cloud-${field}`] ? "password" : "text"}
onChange={(e)=>handleChange("cloud",field,e.target.value)}
/>

{isSensitiveField(field) && (
<span
onClick={()=>setShowField({
...showField,
[`cloud-${field}`]: !showField[`cloud-${field}`]
})}
className="absolute right-3 top-3 cursor-pointer"
>
{showField[`source-${field}`] ? <FaEyeSlash /> : <FaEye />}
</span>
)}

</div>
          ))}

        </div>


        {/* TARGET */}

        <div className="bg-white p-6 rounded-2xl shadow-lg">

          <h2 className="text-xl font-semibold mb-4 text-purple-600">
            Target
          </h2>

          <select
          className="input"
          value={selectedTarget}
          onChange={(e)=>setSelectedTarget(e.target.value)}
          >

          {Object.keys(targetConfig).map((key)=>(
            <option key={key}>{key}</option>
          ))}

          </select>

          {selectedTarget && Object.keys(targetConfig[selectedTarget] || {}).map((field)=>(
            <div key={field} className="relative">

<input
className="input pr-10"
placeholder={field}
type={isSensitiveField(field) && !showField[`target-${field}`] ? "password" : "text"}
onChange={(e)=>handleChange("target",field,e.target.value)}
/>

{isSensitiveField(field) && (
<span
onClick={()=>setShowField({
...showField,
[`target-${field}`]: !showField[`target-${field}`]
})}
className="absolute right-3 top-3 cursor-pointer"
>
{showField[`source-${field}`] ? <FaEyeSlash /> : <FaEye />}
</span>
)}

</div>
          ))}

        </div>

      </div>


      {/* BUTTONS */}

      <div className="mt-12 text-center space-x-4">

        <button
        onClick={handleSaveConfiguration}
        className="bg-indigo-600 hover:bg-indigo-700 text-white px-10 py-3 rounded-xl text-lg shadow-lg"
        >
          Save Configuration
        </button>

        {showMapperButton && (

        <button
        onClick={()=>navigate("/mapper")}
        className="bg-green-600 hover:bg-green-700 text-white px-10 py-3 rounded-xl text-lg shadow-lg"
        >
          Go To Source Mapper
        </button>

        )}

      </div>

    </div>

  )

}

export default Connection